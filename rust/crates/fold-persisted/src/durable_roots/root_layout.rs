//! The marks a birth root may carry before its kind.
//!
//! A mark is the format byte, a tag and one word of eight bytes, the most significant first. The custody mark comes
//! before the floor mark, and each occurs at most once. [`split`] refuses bytes that spell the marks any other way, so
//! a root has one set of marks. The Verus area `root_frame` proves it. The fixed parts under the marks are
//! the records of `stored`. The rest of a root is CBOR and protobuf, which [`super::ColdRoot::decode`] compares with a
//! second encoding.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::big_endian;

pub(super) const FORMAT: u8 = 23;
pub(super) const STAMPED_BIRTH: u8 = 4;
pub(super) const WITNESSED_FLOOR: u8 = 7;

/// The marks of a birth root. A published root has none.
pub(super) struct Marks {
    pub(super) custody_edep: Option<u64>,
    /// The bits of the signed time.
    pub(super) witnessed_floor: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn mark(tag: u8, word: Option<u64>) -> Seq<u8> {
    match word {
        Some(n) => seq![FORMAT, tag] + big_endian::bytes(n),
        None => Seq::empty(),
    }
}

pub(super) open spec fn starts(bytes: Seq<u8>, tag: u8) -> bool {
    bytes.len() >= 2 && bytes[0] == FORMAT && bytes[1] == tag
}

/// No mark is left at the front.
pub(super) open spec fn bare(root: Seq<u8>) -> bool {
    !starts(root, STAMPED_BIRTH) && !starts(root, WITNESSED_FLOOR)
}

pub(super) open spec fn marked(marks: Marks, root: Seq<u8>) -> Seq<u8> {
    mark(STAMPED_BIRTH, marks.custody_edep) + (mark(WITNESSED_FLOOR, marks.witnessed_floor) + root)
}

proof fn one_mark(tag: u8, left: Option<u64>, root: Seq<u8>, right: Option<u64>, other: Seq<u8>)
    requires
        mark(tag, left) + root == mark(tag, right) + other,
        left is None ==> !starts(root, tag),
        right is None ==> !starts(other, tag),
    ensures left == right, root == other,
{
    let (a, b) = (mark(tag, left) + root, mark(tag, right) + other);
    if left is None { assert(a =~= root); } else { assert(starts(a, tag)); }
    if right is None { assert(b =~= other); } else { assert(starts(b, tag)); }
    if let (Some(n), Some(m)) = (left, right) {
        assert(a.subrange(2, 10) =~= big_endian::bytes(n));
        assert(b.subrange(2, 10) =~= big_endian::bytes(m));
        big_endian::value_bytes(n);
        big_endian::value_bytes(m);
        assert(a.skip(10) =~= root);
        assert(b.skip(10) =~= other);
    }
}

/// The floor mark is no custody mark.
proof fn floor_is_no_custody(floor: Option<u64>, root: Seq<u8>)
    requires bare(root),
    ensures !starts(mark(WITNESSED_FLOOR, floor) + root, STAMPED_BIRTH),
{
    let bytes = mark(WITNESSED_FLOOR, floor) + root;
    if floor is None { assert(bytes =~= root); } else { assert(bytes[1] == WITNESSED_FLOOR); }
}

/// Law ROOT-MARKS-1. Two roots with the same bytes carry the same marks before the same root.
pub(super) proof fn one_set_of_marks(marks: Marks, root: Seq<u8>, others: Marks, other: Seq<u8>)
    requires bare(root), bare(other), marked(marks, root) == marked(others, other),
    ensures marks == others, root == other,
{
    floor_is_no_custody(marks.witnessed_floor, root);
    floor_is_no_custody(others.witnessed_floor, other);
    one_mark(STAMPED_BIRTH, marks.custody_edep, mark(WITNESSED_FLOOR, marks.witnessed_floor) + root,
        others.custody_edep, mark(WITNESSED_FLOOR, others.witnessed_floor) + other);
    one_mark(WITNESSED_FLOOR, marks.witnessed_floor, root, others.witnessed_floor, other);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == mark(tag, Some(word))))]
fn spelled(tag: u8, word: u64) -> [u8; 10] {
    let w = big_endian::encode(word);
    let out = [FORMAT, tag, w[0], w[1], w[2], w[3], w[4], w[5], w[6], w[7]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= mark(tag, Some(word))); }
    out
}

/// The bytes of `root` under `marks`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == marked(*marks, root@)))]
pub(super) fn join(marks: &Marks, root: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(20);
    if let Some(dependency) = marks.custody_edep {
        let custody = spelled(STAMPED_BIRTH, dependency);
        bytes.extend_from_slice(&custody);
    }
    if let Some(time) = marks.witnessed_floor {
        let floor = spelled(WITNESSED_FLOOR, time);
        bytes.extend_from_slice(&floor);
    }
    bytes.extend_from_slice(root);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= marked(*marks, root@)); }
    bytes
}

/// The word of a mark at the front, if one is there. None for a mark cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((word, rest)) ==> bytes@ == mark(tag, word) + rest@ && (word is None ==> !starts(rest@, tag)),
    out is None ==> starts(bytes@, tag) && bytes@.len() < 10,
))]
fn take(bytes: &[u8], tag: u8) -> Option<(Option<u64>, &[u8])> {
    if bytes.len() < 2 || bytes[0] != FORMAT || bytes[1] != tag {
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= mark(tag, None) + bytes@); }
        return Some((None, bytes));
    }
    let body = &bytes[2..];
    match big_endian::split(body) {
        None => None,
        Some((word, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@ =~= mark(tag, Some(word)) + rest@); }
            Some((Some(word), rest))
        }
    }
}

/// The marks of a root's bytes and the root under them. None for bytes that no root and marks give.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((marks, root)) ==> bare(root@) && bytes@ == marked(marks, root@),
    out is None ==> forall|marks: Marks, root: Seq<u8>| bare(root) ==> bytes@ != #[trigger] marked(marks, root),
))]
pub(super) fn split(bytes: &[u8]) -> Option<(Marks, &[u8])> {
    let Some((custody_edep, rest)) = take(bytes, STAMPED_BIRTH) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|marks: Marks, root: Seq<u8>| bare(root) implies bytes@ != #[trigger] marked(marks, root) by {
                floor_is_no_custody(marks.witnessed_floor, root);
                if marks.custody_edep is None {
                    assert(marked(marks, root) =~= mark(WITNESSED_FLOOR, marks.witnessed_floor) + root);
                } else {
                    assert(marked(marks, root).len() >= 10);
                }
            }
        }
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|marks: Marks, root: Seq<u8>| bare(root) && bytes@ == #[trigger] marked(marks, root)
            implies rest@ == mark(WITNESSED_FLOOR, marks.witnessed_floor) + root by {
            floor_is_no_custody(marks.witnessed_floor, root);
            one_mark(STAMPED_BIRTH, custody_edep, rest@, marks.custody_edep, mark(WITNESSED_FLOOR, marks.witnessed_floor) + root);
        }
    }
    let Some((witnessed_floor, root)) = take(rest, WITNESSED_FLOOR) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|marks: Marks, root: Seq<u8>| bare(root) implies bytes@ != #[trigger] marked(marks, root) by {
                let under = mark(WITNESSED_FLOOR, marks.witnessed_floor) + root;
                if marks.witnessed_floor is None { assert(under =~= root); } else { assert(under.len() >= 10); }
            }
        }
        return None;
    };
    if root.len() >= 2 && root[0] == FORMAT && (root[1] == STAMPED_BIRTH || root[1] == WITNESSED_FLOOR) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|marks: Marks, other: Seq<u8>| bare(other) implies bytes@ != #[trigger] marked(marks, other) by {
                if bytes@ == marked(marks, other) {
                    one_mark(WITNESSED_FLOOR, witnessed_floor, root@, marks.witnessed_floor, other);
                }
            }
        }
        return None;
    }
    Some((Marks { custody_edep, witnessed_floor }, root))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_read_back_in_their_one_order_and_no_other() {
        let root = [FORMAT, 5, 1, 2, 3];
        for custody_edep in [None, Some(0), Some(9)] {
            for witnessed_floor in [None, Some(0), Some(u64::MAX)] {
                let bytes = join(&Marks { custody_edep, witnessed_floor }, &root);
                let (marks, read) = split(&bytes).unwrap();
                assert_eq!((marks.custody_edep, marks.witnessed_floor, read), (custody_edep, witnessed_floor, &root[..]));
            }
        }
        let (custody, floor) = (spelled(STAMPED_BIRTH, 1), spelled(WITNESSED_FLOOR, 2));
        for refused in [[&floor[..], &custody], [&custody, &custody], [&floor, &floor], [&custody, &floor[..9]], [&[], &custody[..9]]] {
            assert!(split(&refused.concat()).is_none(), "{refused:?}");
        }
        let other = [FORMAT + 1, STAMPED_BIRTH];
        assert_eq!(split(&other).unwrap().1, other, "another format is not read as a mark");
    }
}
