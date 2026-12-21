//! Numeric predicates are self-contained postfix runs ending in a comparison.
//! Only the comparison result reaches the surrounding boolean stack.
use super::{comparison, emit, identifier, keyword, skip};

fn precedence(op: u8) -> u8 {
    match op {
        b'~' => 3,
        b'*' | b'/' => 2,
        b'+' | b'-' => 1,
        _ => 0,
    }
}

#[derive(Default)]
struct Depth {
    operators: usize,
    groups: usize,
}

fn digits(input: &[u8]) -> usize {
    input.iter().take_while(|c| c.is_ascii_digit()).count()
}

fn sign(input: &[u8]) -> usize {
    usize::from(matches!(input.first(), Some(b'+' | b'-')))
}

fn operand<'a>(input: &'a [u8], out: &mut [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let start = sign(input);
    let whole = digits(input.get(start..)?);
    let mut end = start + whole;
    let point = input.get(end) == Some(&b'.');
    if whole == 0 && !point {
        let (name, tail) = identifier(input)?;
        if name == b"JMSType" {
            return None;
        }
        emit(out, pos, &[b'D', u8::try_from(name.len()).ok()?])?;
        emit(out, pos, name)?;
        return Some(tail);
    }
    if point {
        end += 1;
        let fraction = digits(input.get(end..)?);
        if whole + fraction == 0 {
            return None;
        }
        end += fraction;
    }
    let mantissa = end;
    let exponent = matches!(input.get(end), Some(b'e' | b'E'));
    if exponent {
        end += 1;
        end += sign(input.get(end..)?);
        let width = digits(input.get(end..)?);
        if width == 0 {
            return None;
        }
        end += width;
    }
    let (number, tail) = input.split_at_checked(end)?;
    if tail
        .first()
        .is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$'))
    {
        return None;
    }
    let literal = core::str::from_utf8(number).ok()?;
    if point || exponent {
        let value = literal.parse::<f64>().ok()?;
        // A nonzero literal rounded to zero is outside the supported range.
        if !value.is_finite()
            || (value == 0.0
                && number
                    .get(..mantissa)?
                    .iter()
                    .any(|b| matches!(b, b'1'..=b'9')))
        {
            return None;
        }
        emit(out, pos, b"X")?;
        emit(out, pos, &value.to_be_bytes())?;
    } else {
        let value = literal.parse::<i64>().ok()?;
        emit(out, pos, b"N")?;
        emit(out, pos, &value.to_be_bytes())?;
    }
    Some(skip(tail))
}

fn expression<'a>(mut rest: &'a [u8], out: &mut [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let mut ops = [0; 255];
    let mut depth = Depth::default();
    let mut need_value = true;
    for _ in 0..=rest.len() {
        if need_value {
            let (&op, tail) = rest.split_first()?;
            if op == b'('
                || (matches!(op, b'+' | b'-')
                    && !tail
                        .first()
                        .is_some_and(|b| b.is_ascii_digit() || *b == b'.'))
            {
                if op != b'+' {
                    *ops.get_mut(depth.operators)? = if op == b'-' { b'~' } else { b'(' };
                    depth.operators += 1;
                    depth.groups += usize::from(op == b'(');
                }
                rest = skip(tail);
            } else {
                rest = operand(rest, out, pos)?;
                need_value = false;
            }
            continue;
        }
        let next = rest.first().copied().unwrap_or_default();
        let rank = if matches!(next, b'+' | b'-' | b'*' | b'/') {
            precedence(next)
        } else {
            0
        };
        for _ in 0..depth.operators {
            let top = *ops.get(depth.operators - 1)?;
            if top == b'(' || precedence(top) < rank {
                break;
            }
            depth.operators -= 1;
            emit(out, pos, &[top])?;
        }
        if rank != 0 {
            *ops.get_mut(depth.operators)? = next;
            depth.operators += 1;
            need_value = true;
        } else if depth.groups == 0 {
            return Some(rest);
        } else if next == b')' {
            depth.operators = depth.operators.checked_sub(1)?;
            depth.groups -= 1;
        } else {
            return None;
        }
        rest = skip(rest.get(1..)?);
    }
    None
}

pub(super) fn predicate<'a>(input: &'a [u8], out: &mut [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let mut end = *pos;
    let rest = expression(input, out, &mut end)?;
    let negative = keyword(rest, b"NOT");
    let (tail, invert) = if let Some(rhs) = keyword(negative.unwrap_or(rest), b"BETWEEN") {
        let middle = expression(rhs, out, &mut end)?;
        let tail = expression(keyword(middle, b"AND")?, out, &mut end)?;
        emit(out, &mut end, b"R")?;
        (tail, negative.is_some())
    } else {
        let (op, rhs) = comparison(rest)?;
        let tail = expression(rhs, out, &mut end)?;
        emit(
            out,
            &mut end,
            match op {
                b'=' | b'!' => b"q",
                b'<' => b"l",
                b'>' => b"g",
                b'L' => b"m",
                b'G' => b"M",
                _ => return None,
            },
        )?;
        (tail, op == b'!')
    };
    if invert {
        emit(out, &mut end, b"!")?;
    }
    *pos = end;
    Some(tail)
}
