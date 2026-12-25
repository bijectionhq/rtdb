//! Who is let in, and as whom.
//!
//! The first login rule for a name decides how its bearer proves itself. The name that a caller types only picks the method: who
//! is let in is the name that was proved, and the rules must give it the same method. These steps read the rules, say what a login
//! becomes with and without a capability chain, and which accounts have authority over a whole database. The Verus area
//! `login_rules` proves this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Each place is compared with the length before it is read.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;

/// Where a caller stands to the address of a rule.
#[derive(Clone, Copy)]
pub enum Place {
    /// The rule names no address.
    Anywhere,
    Inside,
    Outside,
    /// The rule names an address and that of the caller is not known.
    Unknown,
}

/// One login rule, as it reads for one caller.
#[derive(Clone, Copy)]
pub struct Rule<'a> {
    /// The only name that the rule is for, or none for every name.
    pub user: Option<&'a [u8]>,
    pub place: Place,
    /// Whether the rule asks for the method by which the login was made.
    pub gives: bool,
}

/// What a login has shown.
#[derive(Clone, Copy)]
pub enum Shown {
    /// An account, by its secret or its provider.
    Account,
    /// A name alone, which a rule trusts.
    Name,
    Nothing,
}

/// What a login becomes.
#[derive(Clone, Copy)]
pub enum Admitted {
    /// The account or the trusted name, with the rights that the configuration gives it.
    Configured,
    /// The chain, carried by the proved account.
    ChainOfAccount,
    /// The chain, for the key alone.
    ChainOfKey,
    NoKey,
    NoRoots,
    Nobody,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn bears(name: Option<&[u8]>, user: Seq<u8>) -> bool {
    match name { Some(name) => name@ == user, None => false }
}

/// Whether the rule is for a caller of this name.
pub open spec fn is_for(rule: Rule, name: Option<&[u8]>) -> bool {
    match rule.user { Some(user) => bears(name, user@), None => true }
}

/// Whether the rule leaves the caller to the rules after it.
pub open spec fn passes(rule: Rule, name: Option<&[u8]>) -> bool {
    !is_for(rule, name) || rule.place is Outside
}

/// Whether the rule at `at` decides for the name: it is for it, where the caller is, and every rule before leaves the caller to it.
pub open spec fn decides(rules: Seq<Rule>, name: Option<&[u8]>, at: int) -> bool {
    &&& 0 <= at < rules.len()
    &&& is_for(rules[at], name)
    &&& (rules[at].place is Anywhere || rules[at].place is Inside)
    &&& forall|i: int| 0 <= i < at ==> passes(#[trigger] rules[i], name)
}

/// Whether the rule that decides for the name asks for the method of the login.
pub open spec fn gives(rules: Seq<Rule>, name: Option<&[u8]>) -> bool {
    exists|at: int| #[trigger] decides(rules, name, at) && rules[at].gives
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bears(name, user@)))]
fn is_name(name: Option<&[u8]>, user: &[u8]) -> bool {
    match name {
        Some(name) => matches!(lex::compare(name, user), Ordering::Equal),
        None => false,
    }
}

/// The place of the rule that decides for a name: the first one that is for it and does not name an address elsewhere. None lets
/// nobody in. A rule for the name with an address that cannot be compared ends the search, so no later rule stands in.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> decides(rules@, name, at as int),
        out is None ==> forall|at: int| !decides(rules@, name, at),
))]
pub fn deciding_rule(rules: &[Rule<'_>], name: Option<&[u8]>) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rules@.len(),
            forall|i: int| 0 <= i < at ==> passes(#[trigger] rules@[i], name),
        decreases rules@.len() - at,
    ))]
    while at < rules.len() {
        let rule = rules[at];
        let named = match rule.user {
            Some(user) => is_name(name, user),
            None => true,
        };
        if named {
            match rule.place {
                Place::Anywhere | Place::Inside => return Some(at),
                Place::Unknown => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|other: int| !decides(rules@, name, other) by {
                            if decides(rules@, name, other) && other > at {
                                assert(passes(rules@[at as int], name));
                            }
                        }
                    }
                    return None;
                }
                Place::Outside => {}
            }
        }
        at += 1;
    }
    None
}

/// Whether the rule that decides for the name asks for the method of the login.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gives(rules@, name)))]
fn is_given(rules: &[Rule<'_>], name: Option<&[u8]>) -> bool {
    match deciding_rule(rules, name) {
        Some(at) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: int| decides(rules@, name, other) implies other == at by {
                    if other < at {
                        assert(passes(rules@[other], name));
                    }
                    if other > at {
                        assert(passes(rules@[at as int], name));
                    }
                }
            }
            rules[at].gives
        }
        None => false,
    }
}

/// Whether a login is let in, whatever its method: the rules give that method to the name that is let in, and also to the name
/// that was typed, if one was. So nobody comes in by a rule for somebody else, nor by a weaker method than its own rule asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (gives(rules@, Some(who)) && (typed is Some ==> gives(rules@, typed))),
))]
pub fn lets_in(rules: &[Rule<'_>], typed: Option<&[u8]>, who: &[u8]) -> bool {
    is_given(rules, Some(who)) && (typed.is_none() || is_given(rules, typed))
}

/// Whether an address is in a block: their first `prefix` of `width` bits are the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prefix <= width <= 128,
    ensures out == (prefix == 0 || network >> ((width - prefix) as u128) == address >> ((width - prefix) as u128)),
))]
pub fn in_block(network: u128, address: u128, width: u128, prefix: u128) -> bool {
    if prefix == 0 {
        return true;
    }
    let rest = width - prefix;
    (network >> rest) == (address >> rest)
}

/// What a login becomes. A chain needs the key that the connection proved and the roots of its cell. A name that was only typed
/// carries no chain: the chain is then the key's alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (chain, keyed, roots, shown) {
        (true, false, _, _) => Admitted::NoKey,
        (true, true, false, _) => Admitted::NoRoots,
        (true, true, true, Shown::Account) => Admitted::ChainOfAccount,
        (true, true, true, _) => Admitted::ChainOfKey,
        (false, _, _, Shown::Nothing) => Admitted::Nobody,
        (false, _, _, _) => Admitted::Configured,
    },
))]
pub fn admitted(shown: Shown, chain: bool, keyed: bool, roots: bool) -> Admitted {
    if !chain {
        return match shown {
            Shown::Account | Shown::Name => Admitted::Configured,
            Shown::Nothing => Admitted::Nobody,
        };
    }
    if !keyed {
        return Admitted::NoKey;
    }
    if !roots {
        return Admitted::NoRoots;
    }
    match shown {
        Shown::Account => Admitted::ChainOfAccount,
        Shown::Name | Shown::Nothing => Admitted::ChainOfKey,
    }
}

/// Whether a right counts for an operation on a whole database: the actor is known, holds it, and sees every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (known && holds && all_labels)))]
pub fn over_whole_database(known: bool, holds: bool, all_labels: bool) -> bool {
    known && holds && all_labels
}

/// Whether a grant covers a write of rows with some labels: it gives Write, and every label is one that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (writes && (all_labels || each_label_named))))]
pub fn covers_write(writes: bool, all_labels: bool, each_label_named: bool) -> bool {
    writes && (all_labels || each_label_named)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rule_for_somebody_else_lets_nobody_in() {
        let any = Rule { user: None, place: Place::Anywhere, gives: true };
        let service = [Rule { user: Some(b"svc"), ..any }];
        assert!(lets_in(&service, Some(b"svc"), b"svc"));
        assert!(!lets_in(&service, Some(b"svc"), b"mallory"));
        let stricter = [Rule { user: Some(b"alice"), gives: false, ..any }, any];
        assert!(!lets_in(&stricter, Some(b"ALICE"), b"alice"));
        assert!(!lets_in(&stricter, Some(b"alice"), b"bob"));
        assert!(lets_in(&stricter, None, b"bob"));
        assert!(!lets_in(&[Rule { place: Place::Unknown, ..any }, any], None, b"bob"));
    }

    #[test]
    fn a_block_is_compared_by_its_first_bits() {
        let address = |text: &str| u128::from(u32::from(text.parse::<std::net::Ipv4Addr>().unwrap()));
        assert!(in_block(address("10.0.0.0"), address("10.255.1.2"), 32, 8));
        assert!(!in_block(address("10.0.0.0"), address("11.0.0.0"), 32, 8));
        assert!(!in_block(address("10.0.0.1"), address("10.0.0.2"), 32, 32));
        assert!(in_block(0, u128::MAX, 128, 0));
        assert!(!in_block(1, 2, 128, 128));
    }
}
