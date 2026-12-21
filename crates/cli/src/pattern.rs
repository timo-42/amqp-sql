//! Offline compilation only. Never linked into the broker's runtime paths.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::permissions::{ACCEPT, MAX_POLICY, MAX_PROGRAM, Permissions};
use regex_automata::{
    Input,
    dfa::{Automaton, dense},
    nfa::thompson,
    util::syntax,
};

pub(super) fn compile(pattern: &str) -> Option<Vec<u8>> {
    if pattern.is_empty() {
        return Some(vec![0]);
    }
    if pattern == ".*" {
        return Some(vec![1]);
    }
    if pattern.len() > 255 {
        return None;
    }
    let limit = Some(1024 * 1024);
    let dfa = dense::Builder::new()
        .configure(
            dense::Config::new()
                .dfa_size_limit(limit)
                .determinize_size_limit(limit),
        )
        .syntax(syntax::Config::new().nest_limit(32))
        .thompson(thompson::Config::new().nfa_size_limit(limit))
        .build(pattern)
        .ok()?;
    let width = u8::try_from(dfa.alphabet_len().checked_sub(1)?).ok()?;
    let mut table = Vec::with_capacity(MAX_PROGRAM);
    table.extend_from_slice(&[2, width]);
    let mut representatives = [0; 256];
    for b in 0..=255u8 {
        let col = dfa.byte_classes().get(b);
        table.push(col);
        *representatives.get_mut(usize::from(col))? = b;
    }
    let mut states = Vec::with_capacity(255);
    states.push(dfa.start_state_forward(&Input::new(b"")).ok()?);
    // Enumerate reachable states in row order. A match terminates search.
    for i in 0..255 {
        let state = *states.get(i)?;
        if table.len() + 1 + usize::from(width) > MAX_PROGRAM {
            return None;
        }
        table.push(u8::from(dfa.is_match_state(dfa.next_eoi_state(state))));
        for &b in representatives.get(..usize::from(width))? {
            let next = dfa.next_state(state, b);
            if dfa.is_quit_state(next) {
                return None;
            }
            if dfa.is_match_state(next) {
                table.push(ACCEPT);
                continue;
            }
            let id = if let Some(id) = states.iter().position(|&s| s == next) {
                id
            } else {
                if states.len() == 255 {
                    return None;
                }
                states.push(next);
                states.len() - 1
            };
            table.push(u8::try_from(id).ok()?);
        }
        if i + 1 == states.len() {
            return Some(table);
        }
    }
    None
}

fn tables<const N: usize>(patterns: [&str; N]) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(MAX_POLICY);
    for p in patterns {
        let table = compile(p)?;
        bytes.extend_from_slice(&u16::try_from(table.len()).ok()?.to_be_bytes());
        bytes.extend_from_slice(&table);
    }
    Some(bytes)
}

pub fn topic([name, write, read]: [&str; 3]) -> Option<Vec<u8>> {
    if !(1..=255).contains(&name.len()) || name.chars().any(char::is_control) {
        return None;
    }
    tables([write, read])
}

pub fn policy(patterns: [&str; 3]) -> Option<Vec<u8>> {
    let bytes = tables(patterns)?;
    let mut checked = Permissions::FULL;
    checked.load(&bytes)?;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use amqp_sql_core::permissions::Right;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn compact_tables_agree_with_engine(
            prefix in prop::sample::select(vec!["^","","^λ?","(?i)^"]),
            group in prop::sample::select(vec!["(foo|bar)","a","[a-z]","[0-9]","λ","."]),
            suffix in prop::sample::select(vec!["$","+","*b$","{1,3}$","?a"]),
            name in "(λ|foo|bar|[a-bA-B0-9.\\n]){0,14}"
        ){
            let expr=format!("{prefix}{group}{suffix}");
            let program=policy([&expr,"",".*"]).ok_or_else(||TestCaseError::fail(expr.clone()))?;
            let mut rules=Permissions::FULL;
            prop_assert!(rules.load(&program).is_some());
            let expected=dense::DFA::new(&expr)?.try_search_fwd(&Input::new(name.as_bytes()))?.is_some();
            prop_assert_eq!(rules.allows(Right::Configure,name.as_bytes()),expected);
            prop_assert!(!rules.allows(Right::Write,name.as_bytes()));
            prop_assert!(rules.allows(Right::Read,name.as_bytes()));
        }
    }
}
