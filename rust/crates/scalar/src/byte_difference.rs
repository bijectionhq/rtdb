//! XTDB's byte comparator: the signed difference at the first big-endian two-byte word that differs.
//!
//! `compare` over text, keywords, UUIDs and binary values answers XTDB's number, not only its sign. It walks both
//! operands in big-endian two-byte words and answers the first nonzero difference of words, then the difference of a
//! last odd byte, then the difference of the lengths, so `compare("ab", "cb") = -512`. [`difference`] computes it.
//! Verus area `byte_difference` proves it equal to the spec `chunk_difference`, and link area `byte_difference`
//! proves that spec equal to Lean `RTDB.Query.Relational.chunkDifference`. Lean `chunkDifference_sign` proves the
//! sign is the lexicographic byte order (`bytesBefore`, the order of `crate::lex::compare`): negative exactly when
//! the left operand comes first, zero exactly when the operands are equal, positive exactly when the right one comes
//! first. A length difference outside `i32` is refused (`None`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The big-endian word of the first two bytes.
// lean-link: byte_difference
pub open spec fn word(bytes: Seq<u8>) -> int {
    (bytes[0] as int) * 256 + (bytes[1] as int)
}

/// XTDB's comparison number: the first nonzero difference of two-byte words, then of a last byte that both
/// operands still have, then of the lengths. Lean `RTDB.Query.Relational.chunkDifference` (link area
/// `byte_difference`).
#[verifier::opaque]
// lean-link: byte_difference = RTDB.Query.Relational.chunkDifference
pub open spec fn chunk_difference(left: Seq<u8>, right: Seq<u8>) -> int
    decreases left.len(),
{
    if left.len() >= 2 && right.len() >= 2 && word(left) != word(right) {
        word(left) - word(right)
    } else if left.len() >= 2 && right.len() >= 2 {
        chunk_difference(left.drop_first().drop_first(), right.drop_first().drop_first())
    } else if left.len() >= 1 && right.len() >= 1 && left[0] != right[0] {
        (left[0] as int) - (right[0] as int)
    } else {
        (left.len() as int) - (right.len() as int)
    }
}

}

/// XTDB's comparison of two byte strings: `chunk_difference`, or `None` when that is a length difference outside
/// `i32`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(value) => value as int == chunk_difference(left@, right@),
            None => chunk_difference(left@, right@) < i32::MIN as int
                || (i32::MAX as int) < chunk_difference(left@, right@),
        },
))]
pub fn difference(left: &[u8], right: &[u8]) -> Option<i32> {
    let common = if left.len() < right.len() { left.len() } else { right.len() };
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(left@.skip(0) =~= left@);
        assert(right@.skip(0) =~= right@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            common as int == if left@.len() < right@.len() { left@.len() as int } else { right@.len() as int },
            at <= common,
            chunk_difference(left@, right@)
                == chunk_difference(left@.skip(at as int), right@.skip(at as int)),
        decreases common - at,
    ))]
    while common - at >= 2 {
        let mine = left[at] as i32 * 256 + left[at + 1] as i32;
        let theirs = right[at] as i32 * 256 + right[at + 1] as i32;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (rest, other) = (left@.skip(at as int), right@.skip(at as int));
            assert(rest[0] == left@[at as int] && rest[1] == left@[at as int + 1]);
            assert(other[0] == right@[at as int] && other[1] == right@[at as int + 1]);
            assert(word(rest) == mine as int && word(other) == theirs as int);
            assert(rest.drop_first().drop_first() =~= left@.skip(at as int + 2));
            assert(other.drop_first().drop_first() =~= right@.skip(at as int + 2));
            assert(chunk_difference(rest, other) == if mine != theirs {
                (mine as int) - (theirs as int)
            } else {
                chunk_difference(left@.skip(at as int + 2), right@.skip(at as int + 2))
            }) by { reveal(chunk_difference); }
        }
        if mine != theirs {
            return Some(mine - theirs);
        }
        at += 2;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (rest, other) = (left@.skip(at as int), right@.skip(at as int));
        assert(rest.len() == left@.len() - at && other.len() == right@.len() - at);
        if at < common {
            assert(rest[0] == left@[at as int] && other[0] == right@[at as int]);
        }
        assert(chunk_difference(rest, other) == if at < common && rest[0] != other[0] {
            (rest[0] as int) - (other[0] as int)
        } else {
            (rest.len() as int) - (other.len() as int)
        }) by { reveal(chunk_difference); }
    }
    if at < common && left[at] != right[at] {
        return Some(left[at] as i32 - right[at] as i32);
    }
    let length = left.len() as i128 - right.len() as i128;
    if length < i32::MIN as i128 || length > i32::MAX as i128 {
        None
    } else {
        Some(length as i32)
    }
}

#[cfg(test)]
mod tests {
    use super::difference;

    #[test]
    fn the_first_differing_word_decides() {
        assert_eq!(difference(b"ab", b"cb"), Some(-512));
        assert_eq!(difference(b"abc", b"abd"), Some(-1));
        assert_eq!(difference(b"ab", b"abc"), Some(-1));
        assert_eq!(difference(b"abcd", b"ab"), Some(2));
        assert_eq!(difference(b"", b""), Some(0));
        assert_eq!(difference(&[1, 0], &[0, 255]), Some(1));
    }
}
