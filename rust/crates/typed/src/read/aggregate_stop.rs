//! Where the page after an aggregate page starts.
//!
//! The Verus area is `aggregate_stop`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex;
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::{below_successor, extends, extension_is_not_before, successor_spec};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first key of the next page. A scan from `start` found an entry first, and `prefix` is what the entry's group shares.
///
/// The prefix can lie before `start`: a bound on a column that the aggregate does not need starts inside the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // The next page starts no earlier than this one stopped, and it finds the entry.
        !lex::before(out@, start@),
        forall|entry: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@) ==> !lex::before(entry, out@),
        // This page notes the keys up to the group ([`GroupsRead`](crate::page_note::GroupsRead)), so no key stands between the two.
        forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@)
            && #[trigger] lex::before(key, out@) ==> extends(key, prefix@) || lex::before(key, prefix@),
))]
pub(super) fn next_start(start: &[u8], prefix: &[u8]) -> Vec<u8> {
    let inside = match lex::compare(prefix, start) {
        Ordering::Less => true,
        _ => false,
    };
    let from = if inside { start } else { prefix };
    let mut next = Vec::with_capacity(from.len());
    next.extend_from_slice(from);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(next@ =~= from@);
        lex::order(prefix@, start@);
        assert forall|entry: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@) implies
            !lex::before(entry, next@) by {
            extension_is_not_before(entry, prefix@);
        }
        assert forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@)
            && #[trigger] lex::before(key, next@) implies extends(key, prefix@) || lex::before(key, prefix@) by {
            let end = successor_spec(prefix@);
            below_successor(entry, prefix@);
            below_successor(key, prefix@);
            if inside && end.len() > 0 {
                lex::order(start@, entry);
                if start@ != entry { lex::transitive(key, start@, entry); }
                lex::transitive(key, entry, end);
            }
        }
    }
    next
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_page_starts_at_the_group_or_at_the_bound_inside_it() {
        assert_eq!(next_start(b"ac", b"a"), b"ac");
        assert_eq!(next_start(b"ac", b"ad"), b"ad");
        assert_eq!(next_start(b"", b"\xff"), b"\xff");
    }
}
