//! Compile subject sets or bounded postfix programs for JMS selectors.
//! The tag starts with a byte that cannot appear in a UTF-8 topic pattern.
use super::Error;
mod arithmetic;

fn skip(input: &[u8]) -> &[u8] {
    input.trim_ascii_start()
}

fn keyword<'a>(input: &'a [u8], word: &[u8]) -> Option<&'a [u8]> {
    let (head, rest) = input.split_at_checked(word.len())?;
    (head.eq_ignore_ascii_case(word)
        && rest
            .first()
            .is_none_or(|b| b.is_ascii_whitespace() || matches!(b, b'(' | b')' | b'\'')))
    .then(|| skip(rest))
}

fn literal<'a>(input: &'a [u8], out: &mut [u8; 255], pos: &mut usize) -> Option<&'a [u8]> {
    let mut rest = input.strip_prefix(b"'")?;
    let len = *pos;
    *pos += 1;
    for _ in 0..input.len() {
        let (&b, tail) = rest.split_first()?;
        rest = tail;
        if b == b'\'' {
            if let Some(tail) = rest.strip_prefix(b"'") {
                rest = tail;
            } else {
                *out.get_mut(len)? = u8::try_from(*pos - len - 1).ok()?;
                return Some(skip(rest));
            }
        }
        *out.get_mut(*pos)? = b;
        *pos += 1;
    }
    None
}

fn predicate<'a>(input: &'a [u8], out: &mut [u8; 255]) -> Option<(usize, &'a [u8])> {
    let mut rest = skip(input);
    let mut pos = 5;
    let reversed = rest.starts_with(b"'");
    rest = if reversed {
        literal(rest, out, &mut pos)?
    } else {
        let tail = rest.strip_prefix(b"JMSType")?;
        if !tail
            .first()
            .is_some_and(|b| b.is_ascii_whitespace() || matches!(b, b'=' | b'<'))
        {
            return None;
        }
        skip(tail)
    };
    let negated = rest.starts_with(b"<>");
    if let Some(rhs) = rest.strip_prefix(b"=").or_else(|| rest.strip_prefix(b"<>")) {
        let rhs = skip(rhs);
        rest = if reversed {
            let tail = rhs.strip_prefix(b"JMSType")?;
            if tail
                .first()
                .is_some_and(|b| !b.is_ascii_whitespace() && *b != b')')
            {
                return None;
            }
            skip(tail)
        } else {
            literal(rhs, out, &mut pos)?
        };
        *out.get_mut(4)? = u8::from(negated);
        return Some((pos, rest));
    }
    if reversed {
        return None;
    }
    let negative = keyword(rest, b"NOT");
    *out.get_mut(4)? = u8::from(negative.is_some());
    rest = skip(keyword(negative.unwrap_or(rest), b"IN")?.strip_prefix(b"(")?);
    // Each list item needs two quotes and a separator or final parenthesis.
    for _ in 0..85 {
        rest = literal(rest, out, &mut pos)?;
        if let Some(tail) = rest.strip_prefix(b")") {
            return Some((pos, skip(tail)));
        }
        rest = skip(rest.strip_prefix(b",")?);
    }
    None
}

// Property predicates are emitted in postfix order. Field names and
// operands are data, never SQL or PostgreSQL identifiers.
fn emit(out: &mut [u8], pos: &mut usize, bytes: &[u8]) -> Option<()> {
    *pos += super::super::copy(out.get_mut(*pos..)?, bytes).ok()?;
    Some(())
}

// Compare only keywords of the same length. Common identifiers need
// at most three case-insensitive tests.
fn reserved(name: &[u8]) -> bool {
    match name.len() {
        2 => {
            name.eq_ignore_ascii_case(b"OR")
                || name.eq_ignore_ascii_case(b"IN")
                || name.eq_ignore_ascii_case(b"IS")
        }
        3 => name.eq_ignore_ascii_case(b"AND") || name.eq_ignore_ascii_case(b"NOT"),
        4 => {
            name.eq_ignore_ascii_case(b"LIKE")
                || name.eq_ignore_ascii_case(b"NULL")
                || name.eq_ignore_ascii_case(b"TRUE")
        }
        5 => name.eq_ignore_ascii_case(b"FALSE"),
        6 => name.eq_ignore_ascii_case(b"ESCAPE"),
        7 => name.eq_ignore_ascii_case(b"BETWEEN"),
        _ => false,
    }
}

fn identifier(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let first = *input.first()?;
    if !first.is_ascii_alphabetic() && !matches!(first, b'_' | b'$') {
        return None;
    }
    let n = input
        .iter()
        .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
        .count();
    let (name, tail) = input.split_at_checked(n)?;
    if (name.starts_with(b"JMS")
        && !matches!(
            name,
            b"JMSType"
                | b"JMSPriority"
                | b"JMSDeliveryMode"
                | b"JMSTimestamp"
                | b"JMSMessageID"
                | b"JMSCorrelationID"
        ))
        || matches!(name, b"CC" | b"BCC")
        || reserved(name)
    {
        return None;
    }
    Some((name, skip(tail)))
}

fn integer<'a>(input: &'a [u8], out: &mut [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let sign = usize::from(matches!(input.first(), Some(b'+' | b'-')));
    let n = sign
        + input
            .get(sign..)?
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
    let (number, tail) = input.split_at_checked(n)?;
    if tail
        .first()
        .is_some_and(|b| !b.is_ascii_whitespace() && !matches!(b, b')' | b'<' | b'>' | b'='))
    {
        return None;
    }
    let value = core::str::from_utf8(number).ok()?.parse::<i64>().ok()?;
    emit(out, pos, &value.to_be_bytes())?;
    Some(skip(tail))
}

fn comparison(rest: &[u8]) -> Option<(u8, &[u8])> {
    [
        (b"<>".as_slice(), b'!'),
        (b"<=", b'L'),
        (b">=", b'G'),
        (b"=", b'='),
        (b"<", b'<'),
        (b">", b'>'),
    ]
    .into_iter()
    .find_map(|(prefix, kind)| rest.strip_prefix(prefix).map(|tail| (kind, skip(tail))))
}

// Normalize a literal on the left to the same instruction as its
// mirror comparison with the identifier first.
fn reversed<'a>(input: &'a [u8], out: &mut [u8; 255], pos: &mut usize) -> Option<&'a [u8]> {
    let mut tmp = [0; 255];
    let mut n = 0;
    let string = input.starts_with(b"'");
    let rest = if string {
        literal(input, &mut tmp, &mut n)?
    } else {
        integer(input, &mut tmp, &mut n)?
    };
    let (kind, rhs) = comparison(rest)?;
    let (field, tail) = identifier(rhs)?;
    let code = match kind {
        b'=' | b'!' if string => b'S',
        _ if string || field == b"JMSType" => return None,
        b'<' => b'>',
        b'>' => b'<',
        b'L' => b'G',
        b'G' => b'L',
        _ => b'=',
    };
    emit(out, pos, &[code, u8::try_from(field.len()).ok()?])?;
    emit(out, pos, field)?;
    emit(out, pos, tmp.get(..n)?)?;
    if kind == b'!' {
        emit(out, pos, b"!")?;
    }
    Some(tail)
}

// Wildcards use bytes that cannot occur in UTF-8. An escaped wildcard
// stays literal, including when the escape is itself a wildcard.
fn like_pattern<'a>(input: &'a [u8], out: &mut [u8; 255], pos: &mut usize) -> Option<&'a [u8]> {
    let mut scratch = [0; 255];
    let mut end = 0;
    let mut tail = literal(input, &mut scratch, &mut end)?;
    let escape = if let Some(rhs) = keyword(tail, b"ESCAPE") {
        let start = end + 1;
        tail = literal(rhs, &mut scratch, &mut end)?;
        let mut chars = core::str::from_utf8(scratch.get(start..end)?).ok()?.chars();
        let ch = chars.next()?;
        if chars.next().is_some() {
            return None;
        }
        end = start - 1;
        Some(ch)
    } else {
        None
    };
    let size = *pos;
    emit(out, pos, &[0])?;
    let mut escaped = false;
    for ch in core::str::from_utf8(scratch.get(1..end)?).ok()?.chars() {
        if !escaped && Some(ch) == escape {
            escaped = true;
            continue;
        }
        match (escaped, ch) {
            (false, '%') => emit(out, pos, &[0xff])?,
            (false, '_') => emit(out, pos, &[0xfe])?,
            _ => emit(out, pos, ch.encode_utf8(&mut [0; 4]).as_bytes())?,
        }
        escaped = false;
    }
    if escaped {
        return None;
    }
    *out.get_mut(size)? = u8::try_from(*pos - size - 1).ok()?;
    Some(tail)
}

#[inline]
fn field_predicate<'a>(input: &'a [u8], out: &mut [u8; 255], pos: &mut usize) -> Option<&'a [u8]> {
    if matches!(input.first(), Some(b'0'..=b'9' | b'+' | b'-' | b'\'')) {
        return reversed(input, out, pos);
    }
    let (field, rest) = identifier(input)?;
    let op = *pos;
    emit(out, pos, &[0, u8::try_from(field.len()).ok()?])?;
    emit(out, pos, field)?;
    if let Some(rhs) = keyword(rest, b"IS") {
        let negative = keyword(rhs, b"NOT");
        *out.get_mut(op)? = if negative.is_some() { b'P' } else { b'Z' };
        return keyword(negative.unwrap_or(rhs), b"NULL");
    }
    let negative = keyword(rest, b"NOT");
    let operator = negative.unwrap_or(rest);
    let special = if let Some(rhs) = keyword(operator, b"LIKE") {
        *out.get_mut(op)? = b'W';
        Some(like_pattern(rhs, out, pos)?)
    } else if let Some(rhs) = keyword(operator, b"BETWEEN") {
        if field == b"JMSType" {
            return None;
        }
        *out.get_mut(op)? = b'B';
        let tail = integer(rhs, out, pos)?;
        Some(integer(keyword(tail, b"AND")?, out, pos)?)
    } else {
        None
    };
    if let Some(tail) = special {
        if negative.is_some() {
            emit(out, pos, b"!")?;
        }
        return Some(tail);
    }
    if let Some(list) = keyword(operator, b"IN") {
        *out.get_mut(op)? = b'I';
        let size = *pos;
        emit(out, pos, &[0])?;
        let mut tail = skip(list.strip_prefix(b"(")?);
        for _ in 0..85 {
            tail = literal(tail, out, pos)?;
            if let Some(end) = tail.strip_prefix(b")") {
                *out.get_mut(size)? = u8::try_from(*pos - size - 1).ok()?;
                if negative.is_some() {
                    emit(out, pos, b"!")?;
                }
                return Some(skip(end));
            }
            tail = skip(tail.strip_prefix(b",")?);
        }
        return None;
    }
    let (kind, rhs) = comparison(rest)?;
    let equality = matches!(kind, b'=' | b'!');
    let (code, tail) = if equality && rhs.starts_with(b"'") {
        (b'S', literal(rhs, out, pos)?)
    } else if let Some(tail) = keyword(rhs, b"TRUE").filter(|_| equality) {
        (b't', tail)
    } else if let Some(tail) = keyword(rhs, b"FALSE").filter(|_| equality) {
        (b'f', tail)
    } else {
        (if equality { b'=' } else { kind }, integer(rhs, out, pos)?)
    };
    if field == b"JMSType" && code != b'S' {
        return None;
    }
    *out.get_mut(op)? = code;
    if kind == b'!' {
        emit(out, pos, b"!")?;
    }
    Some(tail)
}

// Each distinct literal has a bit. The high bit represents every subject
// outside the list. There are fewer than 85 literals in 255 input bytes.
#[derive(Default)]
struct Literals {
    used: usize,
}

impl Literals {
    fn intern(&mut self, out: &mut [u8], entry: &[u8]) -> Option<u128> {
        let mut start = 0;
        for index in 0..85 {
            if start == self.used {
                self.used += super::super::copy(out.get_mut(start..)?, entry).ok()?;
                return Some(1u128 << index);
            }
            let end = start + 1 + usize::from(*out.get(start)?);
            if out.get(start..end)? == entry {
                return Some(1u128 << index);
            }
            start = end;
        }
        None
    }

    fn mask(&mut self, out: &mut [u8], negative: bool, mut entries: &[u8]) -> Option<u128> {
        let mut bits = 0;
        for _ in 0..85 {
            if entries.is_empty() {
                return Some(if negative { !bits } else { bits });
            }
            let size = 1 + usize::from(*entries.first()?);
            let (item, tail) = entries.split_at_checked(size)?;
            bits |= self.intern(out, item)?;
            entries = tail;
        }
        None
    }

    fn finish(&self, out: &mut [u8], result: u128) -> Option<usize> {
        let negative = result >> 127 != 0;
        *out.get_mut(4)? = u8::from(negative);
        let mut bits = if negative { !result } else { result };
        let mut start = 5;
        let mut dest = 5;
        for _ in 0..85 {
            if start == self.used + 5 {
                return Some(dest);
            }
            let size = 1 + usize::from(*out.get(start)?);
            let end = start + size;
            if bits & 1 != 0 {
                out.get_mut(..end)?.copy_within(start..end, dest);
                dest += size;
            }
            start = end;
            bits >>= 1;
        }
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Op {
    Open,
    Or,
    And,
    Not,
}

struct Stack {
    ops: [Op; 255],
    depth: usize,
    // TRUE is the shortest possible operand.
    values: [u128; 64],
    count: usize,
}

impl Stack {
    fn push(&mut self, op: Op) -> Option<()> {
        *self.ops.get_mut(self.depth)? = op;
        self.depth += 1;
        Some(())
    }

    fn reduce<const FIELDS: bool>(
        &mut self,
        precedence: Op,
        out: &mut [u8],
        pos: &mut usize,
    ) -> Option<()> {
        for _ in 0..self.depth {
            let op = *self.ops.get(self.depth - 1)?;
            if op < precedence || op == Op::Open {
                break;
            }
            self.depth -= 1;
            if FIELDS {
                emit(
                    out,
                    pos,
                    match op {
                        Op::And => b"&",
                        Op::Or => b"|",
                        Op::Not => b"!",
                        Op::Open => return None,
                    },
                )?;
                if op != Op::Not {
                    self.count = self.count.checked_sub(1)?;
                }
                continue;
            }
            let index = self.count.checked_sub(1)?;
            let right = *self.values.get(index)?;
            if op == Op::Not {
                *self.values.get_mut(index)? = !right;
            } else {
                self.count = index;
                let left = self.values.get_mut(index.checked_sub(1)?)?;
                *left = if op == Op::Or {
                    *left | right
                } else {
                    *left & right
                };
            }
        }
        Some(())
    }
}

fn expression<const FIELDS: bool, const ARITHMETIC: bool>(
    mut rest: &[u8],
    out: &mut [u8; 255],
) -> Option<usize> {
    let mut pos = 5;
    if FIELDS {
        *out.get_mut(4)? = 2;
    }
    let mut stack = Stack {
        ops: [Op::Open; 255],
        depth: 0,
        values: [0; 64],
        count: 0,
    };
    let mut literals = Literals::default();
    let mut scratch = [0; 255];
    let mut need_value = true;
    // Each iteration consumes at least one byte or finishes the expression.
    for _ in 0..=rest.len() {
        if need_value {
            if ARITHMETIC && let Some(tail) = arithmetic::predicate(rest, out, &mut pos) {
                *stack.values.get_mut(stack.count)? = 0;
                stack.count += 1;
                rest = tail;
                need_value = false;
                continue;
            }
            if let Some(tail) = rest.strip_prefix(b"(") {
                stack.push(Op::Open)?;
                rest = skip(tail);
                continue;
            }
            if let Some(tail) = keyword(rest, b"NOT") {
                stack.push(Op::Not)?;
                rest = tail;
                continue;
            }
            let (bits, tail) = if let Some(tail) = keyword(rest, b"TRUE") {
                if FIELDS {
                    emit(out, &mut pos, b"T")?;
                }
                (u128::MAX, tail)
            } else if let Some(tail) = keyword(rest, b"FALSE") {
                if FIELDS {
                    emit(out, &mut pos, b"F")?;
                }
                (0, tail)
            } else if FIELDS {
                (0, field_predicate(rest, out, &mut pos)?)
            } else {
                let (n, tail) = predicate(rest, &mut scratch)?;
                let bits =
                    literals.mask(out.get_mut(5..)?, *scratch.get(4)? != 0, scratch.get(5..n)?)?;
                (bits, tail)
            };
            *stack.values.get_mut(stack.count)? = bits;
            stack.count += 1;
            rest = tail;
            need_value = false;
        } else if let Some(tail) = rest.strip_prefix(b")") {
            // A grouped operand may already be fully reduced.
            let top = stack.depth.checked_sub(1)?;
            if stack.ops.get(top) == Some(&Op::Open) {
                stack.depth = top;
            } else {
                stack.reduce::<FIELDS>(Op::Or, out, &mut pos)?;
                stack.depth = stack.depth.checked_sub(1)?;
            }
            rest = skip(tail);
        } else if rest.is_empty() {
            stack.reduce::<FIELDS>(Op::Or, out, &mut pos)?;
            if stack.depth != 0 || stack.count != 1 {
                return None;
            }
            if FIELDS {
                return Some(pos);
            }
            return literals.finish(out, *stack.values.first()?);
        } else {
            let (op, tail) = if let Some(tail) = keyword(rest, b"AND") {
                (Op::And, tail)
            } else {
                (Op::Or, keyword(rest, b"OR")?)
            };
            stack.reduce::<FIELDS>(op, out, &mut pos)?;
            stack.push(op)?;
            rest = tail;
            need_value = true;
        }
    }
    None
}

/// Compile boolean predicates on `JMSType` and application properties.
/// # Errors
/// Invalid UTF-8, unsupported syntax or input or output over 255 bytes.
pub fn compile_selector<'a>(input: &[u8], out: &'a mut [u8; 255]) -> Result<&'a [u8], Error> {
    if input.len() > out.len() || core::str::from_utf8(input).is_err() {
        return Err(Error::Encoding);
    }
    super::super::copy(out, b"\xffJMS")?;
    let input = skip(input);
    // Only a subject predicate, grouping, NOT or a boolean constant can
    // start a subject set. Avoid building that stack for ordinary fields.
    let subject = match input.first() {
        Some(b'J' | b'\'' | b'(' | b'N' | b'n' | b'T' | b't' | b'F' | b'f') => {
            match predicate(input, out) {
                Some((n, [])) => Some(n),
                _ => expression::<false, false>(input, out),
            }
        }
        _ => None,
    };
    let n = subject
        .or_else(|| expression::<true, false>(input, out))
        .or_else(|| expression::<true, true>(input, out))
        .ok_or(Error::Encoding)?;
    out.get(..n).ok_or(Error::Capacity)
}
