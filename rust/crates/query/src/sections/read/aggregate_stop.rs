//! What one group takes of the keys that an aggregate opened, and where the page after it starts.
//!
//! The Verus area is `aggregate_stop`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_storage_encoding::index_key::{intersection, prefix_range};
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::index_key::{below_successor, extends, extension_is_not_before, lies_in, successor_spec};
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
        // This page notes the keys up to the group ([`GroupsRead`](crate::sections::page_note::GroupsRead)), so no key stands between the two.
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

/// The end of a page that has more behind it. The cursor and the note come from this one value, so no page says that more is
/// left and names nothing.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stop {
    /// Where the next page starts.
    pub(super) next: Vec<u8>,
    /// What the keys of the first group left share.
    pub(super) left: Vec<u8>,
}

/// Ends the page before the group of the first entry from `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // The note names the group of the entry that the next page finds first.
        out.left@ == prefix@,
        forall|entry: Seq<u8>| #[trigger] extends(entry, out.left@) && !lex::before(entry, start@) ==> !lex::before(entry, out.next@),
))]
pub(super) fn stopped(start: &[u8], prefix: &[u8]) -> Stop {
    Stop { next: next_start(start, prefix), left: copied(prefix) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// The keys of the group in what remains of a range, and where the rest behind the group starts. The page looks at no key
/// outside the range, each key belongs to one group, and none stands between a group and the rest.
///
/// `prefix` is what the group of the first key that remains shares.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|key: Seq<u8>| #[trigger] lies_in(out.0, key) == (lies_in(*remaining, key) && extends(key, prefix@)),
        forall|key: Seq<u8>| #[trigger] lies_in(*remaining, key) && !lex::before(key, prefix@) && !extends(key, prefix@) ==>
            (out.1 matches Some(rest) && !lex::before(key, rest@)),
        out.1 matches Some(rest) ==> {
            &&& forall|key: Seq<u8>| !#[trigger] lex::before(key, rest@) ==> !extends(key, prefix@)
            // The rest lies in what remained.
            &&& forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, remaining.0@)
                && !#[trigger] lex::before(key, rest@) ==> !lex::before(key, remaining.0@)
        },
))]
pub(super) fn group_part(remaining: &(Vec<u8>, Vec<u8>), prefix: &[u8]) -> ((Vec<u8>, Vec<u8>), Option<Vec<u8>>) {
    let group = prefix_range(copied(prefix));
    let whole = (copied(&remaining.0), copied(&remaining.1));
    // An empty end stands for no end.
    let last = group.1.len() == 0 || whole.1.len() != 0 && match lex::compare(&group.1, &whole.1) {
        Ordering::Less => false,
        _ => true,
    };
    let rest = if last { None } else { Some(copied(&group.1)) };
    #[cfg(verus_keep_ghost)]
    proof! {
        let end = successor_spec(prefix@);
        assert(group.0@ == prefix@ && group.1@ == end);
        lex::order(end, remaining.1@);
        assert forall|key: Seq<u8>| #[trigger] lies_in(group, key) == extends(key, prefix@) by {
            below_successor(key, prefix@);
            if extends(key, prefix@) { extension_is_not_before(key, prefix@); }
        }
        assert forall|key: Seq<u8>| #[trigger] lies_in(whole, key) == lies_in(*remaining, key) by {}
        assert forall|key: Seq<u8>| #[trigger] lies_in(*remaining, key) && !lex::before(key, prefix@) && !extends(key, prefix@)
            implies (rest matches Some(rest) && !lex::before(key, rest@)) by {
            below_successor(key, prefix@);
            if last { lex::leads(key, remaining.1@, end); }
        }
        if rest is Some {
            assert forall|key: Seq<u8>| !#[trigger] lex::before(key, end) implies !extends(key, prefix@) by {
                below_successor(key, prefix@);
            }
            assert forall|entry: Seq<u8>, key: Seq<u8>| #[trigger] extends(entry, prefix@) && !lex::before(entry, remaining.0@)
                && !#[trigger] lex::before(key, end) implies !lex::before(key, remaining.0@) by {
                below_successor(entry, prefix@);
                lex::trails(remaining.0@, entry, end);
                if lex::before(key, remaining.0@) { lex::transitive(key, remaining.0@, end); }
            }
        }
    }
    (intersection(whole, group), rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_takes_its_keys_and_leaves_the_rest() {
        let range = |lo: &[u8], hi: &[u8]| (lo.to_vec(), hi.to_vec());
        assert_eq!(group_part(&range(b"a", b"d"), b"b"), (range(b"b", b"c"), Some(b"c".to_vec())));
        assert_eq!(group_part(&range(b"bb", b"d"), b"b"), (range(b"bb", b"c"), Some(b"c".to_vec())));
        assert_eq!(group_part(&range(b"a", b"bb"), b"b"), (range(b"b", b"bb"), None));
        assert_eq!(group_part(&range(b"a", b"c"), b"b"), (range(b"b", b"c"), None));
        assert_eq!(group_part(&range(b"a", b""), b"b"), (range(b"b", b"c"), Some(b"c".to_vec())));
        assert_eq!(group_part(&range(b"a", b""), b"\xff"), (range(b"\xff", b""), None));
    }

    #[test]
    fn the_next_page_starts_at_the_group_or_at_the_bound_inside_it() {
        assert_eq!(next_start(b"ac", b"a"), b"ac");
        assert_eq!(next_start(b"ac", b"ad"), b"ad");
        assert_eq!(next_start(b"", b"\xff"), b"\xff");
    }
}
