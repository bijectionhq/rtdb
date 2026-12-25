//! Where a page of an aggregate stops, and up to which key it depends on the rows.
//!
//! The Verus area is `aggregate_stop`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::{index_key::successor, lex};
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::{below_successor, ends_above, extends, extension_is_not_before};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A page stopped at the first entry that it leaves.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct AggregateStop {
    /// The first key of the next page.
    pub(super) next: Vec<u8>,
    /// The page depends on the keys below this one, or on all of them where it is empty.
    pub(super) end: Vec<u8>,
}

/// Stops before the entry that a scan from `start` found first. `prefix` is what the entry's group shares.
///
/// The prefix can lie before `start`: a bound on a column that the aggregate does not need starts inside the group.
/// The continuation says that an entry is left, so the page depends on every key up to that entry too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // The next page starts no earlier than this one stopped, and it finds the entry.
        !lex::before(out.next@, start@),
        forall|entry: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@) ==>
            !lex::before(entry, out.next@) && ends_above(out.end@, entry),
        // No key stands between the two pages, so a commit that writes one meets one of them.
        forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@)
            && #[trigger] lex::before(key, out.next@) ==> ends_above(out.end@, key),
))]
pub(super) fn stop_before(start: &[u8], prefix: &[u8]) -> AggregateStop {
    let inside = match lex::compare(prefix, start) {
        Ordering::Less => true,
        _ => false,
    };
    let from = if inside { start } else { prefix };
    let mut next = Vec::with_capacity(from.len());
    next.extend_from_slice(from);
    let end = successor(prefix);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(next@ =~= from@);
        lex::order(prefix@, start@);
        assert forall|entry: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@) implies
            !lex::before(entry, next@) && ends_above(end@, entry) by {
            below_successor(entry, prefix@);
            extension_is_not_before(entry, prefix@);
        }
        assert forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, start@)
            && #[trigger] lex::before(key, next@) implies ends_above(end@, key) by {
            below_successor(entry, prefix@);
            below_successor(key, prefix@);
            if inside && end@.len() > 0 {
                lex::order(start@, entry);
                if start@ != entry { lex::transitive(key, start@, entry); }
                lex::transitive(key, entry, end@);
            }
        }
    }
    AggregateStop { next, end }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_depends_on_the_entry_that_it_leaves() {
        // The group is `a`, and the bound of the range starts at `ac`. The entry `af` is left.
        let stop = stop_before(b"ac", b"a");
        assert_eq!((stop.next.as_slice(), stop.end.as_slice()), (&b"ac"[..], &b"b"[..]));
        // The group starts after the start of the range.
        let stop = stop_before(b"ac", b"ad");
        assert_eq!((stop.next.as_slice(), stop.end.as_slice()), (&b"ad"[..], &b"ae"[..]));
        let stop = stop_before(b"", b"\xff");
        assert_eq!((stop.next.as_slice(), stop.end.as_slice()), (&b"\xff"[..], &b""[..]));
    }
}
