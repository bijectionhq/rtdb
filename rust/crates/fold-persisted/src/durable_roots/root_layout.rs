//! The fixed parts of a root's bytes: the marks a birth root may carry before its kind, and the three numbers a
//! published root starts with.
//!
//! A mark is the format byte, a tag and one word of eight bytes, the most significant first. The custody mark comes
//! before the floor mark, and each occurs at most once. [`split`] refuses bytes that spell the marks any other way, so
//! a root has one set of marks. The Verus area `root_frame` proves it. The rest of a root is CBOR and protobuf, which
//! [`super::ColdRoot::decode`] compares with a second encoding.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use super::object_frame::{number, number_of_word, word, word_of_number};

pub(super) const FORMAT: u8 = 23;
pub(super) const STAMPED_BIRTH: u8 = 4;
pub(super) const WITNESSED_FLOOR: u8 = 7;

/// The marks of a birth root. A published root has none.
pub(super) struct Marks {
    pub(super) custody_edep: Option<u64>,
    /// The bits of the signed time.
    pub(super) witnessed_floor: Option<u64>,
}

/// What a published root starts with.
pub(super) struct Position {
    pub(super) through: u64,
    pub(super) last_masking: u64,
    pub(super) depth: u32,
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

pub(super) open spec fn position_bytes(at: Position) -> Seq<u8> {
    big_endian::bytes(at.through) + (big_endian::bytes(at.last_masking) + word(at.depth))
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

/// Law ROOT-POSITION-1. Two published roots with the same bytes start with the same numbers.
pub(super) proof fn one_position(at: Position, rest: Seq<u8>, other: Position, beside: Seq<u8>)
    requires position_bytes(at) + rest == position_bytes(other) + beside,
    ensures at == other, rest == beside,
{
    let (a, b) = (position_bytes(at) + rest, position_bytes(other) + beside);
    assert(a.subrange(0, 8) =~= big_endian::bytes(at.through));
    assert(b.subrange(0, 8) =~= big_endian::bytes(other.through));
    assert(a.subrange(8, 16) =~= big_endian::bytes(at.last_masking));
    assert(b.subrange(8, 16) =~= big_endian::bytes(other.last_masking));
    assert(a.subrange(16, 20) =~= word(at.depth));
    assert(b.subrange(16, 20) =~= word(other.depth));
    big_endian::value_bytes(at.through);
    big_endian::value_bytes(other.through);
    big_endian::value_bytes(at.last_masking);
    big_endian::value_bytes(other.last_masking);
    number_of_word(at.depth);
    number_of_word(other.depth);
    let (n, m) = (word(at.depth), word(other.depth));
    assert(n[0] == m[0] && n[1] == m[1] && n[2] == m[2] && n[3] == m[3]);
    assert(a.skip(20) =~= rest);
    assert(b.skip(20) =~= beside);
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

/// The twenty bytes a published root starts with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == position_bytes(*at)))]
pub(super) fn position(at: &Position) -> [u8; 20] {
    let t = big_endian::encode(at.through);
    let m = big_endian::encode(at.last_masking);
    let n = at.depth;
    let out = [
        t[0], t[1], t[2], t[3], t[4], t[5], t[6], t[7], m[0], m[1], m[2], m[3], m[4], m[5], m[6], m[7],
        (n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= position_bytes(*at)); }
    out
}

/// The numbers a published root starts with and the bytes after them. None for a root cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() >= 20,
    out matches Some((at, rest)) ==> bytes@ == position_bytes(at) + rest@,
))]
pub(super) fn split_position(bytes: &[u8]) -> Option<(Position, &[u8])> {
    let Some((through, after)) = big_endian::split(bytes) else { return None; };
    let Some((last_masking, tail)) = big_endian::split(after) else { return None; };
    if tail.len() < 4 { return None; }
    let depth = (tail[0] as u32) << 24 | (tail[1] as u32) << 16 | (tail[2] as u32) << 8 | tail[3] as u32;
    let rest = &tail[4..];
    let at = Position { through, last_masking, depth };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(depth == number(tail@[0], tail@[1], tail@[2], tail@[3]));
        word_of_number(tail@[0], tail@[1], tail@[2], tail@[3]);
        assert(tail@ =~= word(depth) + rest@);
        assert(bytes@ =~= position_bytes(at) + rest@);
    }
    Some((at, rest))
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

    #[test]
    fn a_position_reads_back_and_a_shortened_one_does_not() {
        let bytes = position(&Position { through: 0x0102, last_masking: u64::MAX, depth: 0x0304_0506 });
        assert_eq!(bytes[6..8], [1, 2]);
        assert_eq!(bytes[16..], [3, 4, 5, 6]);
        let whole = [&bytes[..], b"rest"].concat();
        let (at, rest) = split_position(&whole).unwrap();
        assert_eq!((at.through, at.last_masking, at.depth, rest), (0x0102, u64::MAX, 0x0304_0506, &b"rest"[..]));
        assert!((0..20).all(|end| split_position(&bytes[..end]).is_none()));
    }
}
