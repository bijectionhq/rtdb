//! A physical object key has one root, a simple lowercase UUID, a slash and one shortest lowercase sequence.

use super::object_step::split_key;
use crate::ordered_hex::{fixed, shortest};
#[cfg(verus_keep_ghost)]
use super::object_step::{root_bytes, rooted, slash_at};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn written(database: Seq<u8>, sequence: u64) -> Seq<u8> {
    root_bytes() + fixed::hex(database) + seq![47u8] + shortest::text(sequence)
}

/// All thirty-two digits of a database are distinct from the delimiter.
proof fn components(key: Seq<u8>, database: Seq<u8>, sequence: u64)
    requires database.len() == 16, key == written(database, sequence),
    ensures
        rooted(key), slash_at(key, 9, Some(41usize)),
        key.subrange(9, 41) == fixed::hex(database),
        key.skip(42) == shortest::text(sequence),
{
    fixed::width(database);
    assert forall|i: int| 0 <= i < 9 implies #[trigger] key[i] == root_bytes()[i] by {}
    assert forall|i: int| 9 <= i < 41 && i < key.len() implies #[trigger] key[i] != 47 by {
        assert(key[i] == fixed::hex(database)[i - 9]);
        assert(fixed::valid(fixed::hex(database)[i - 9]));
    }
    assert(key[41] == 47);
    assert(key.subrange(9, 41) =~= fixed::hex(database));
    assert(key.skip(42) =~= shortest::text(sequence));
}

}

/// The returned pair spells the entire key. Every such spelling recovers both original components.
#[allow(clippy::indexing_slicing, reason = "split_key locates a slash inside the key after its root.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((database, sequence)) ==> key@ == written(database@, sequence),
        forall|id: Seq<u8>, n: u64| id.len() == 16 && key@ == #[trigger] written(id, n) ==>
            (out matches Some((database, sequence)) && database@ == id && sequence == n),
))]
pub(super) fn read_key(key: &[u8]) -> Option<([u8; 16], u64)> {
    let split = split_key(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|id: Seq<u8>, n: u64| id.len() == 16 && key@ == #[trigger] written(id, n)
            implies split == Some((9usize, 41usize, 42usize)) by {
            components(key@, id, n);
            match split {
                None => { assert(key@[41] != 47); },
                Some((_, end, _)) => {
                    if end < 41 { assert(key@[end as int] != 47); }
                    if end > 41 { assert(key@[41] != 47); }
                },
            }
        }
    }
    let Some((from, end, position)) = split else { return None; };
    let uuid = &key[from..end];
    let suffix = &key[position..];
    let allocation = fixed::decode_bytes::<16>(uuid);
    let number = shortest::read(suffix);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|id: Seq<u8>, n: u64| id.len() == 16 && key@ == #[trigger] written(id, n)
            implies allocation is Some && allocation->Some_0@ == id && number == Some(n) by {
            components(key@, id, n);
            assert(uuid@ =~= fixed::hex(id));
            fixed::width(id);
            assert forall|i: int| 0 <= i < uuid@.len() implies fixed::valid(#[trigger] uuid@[i]) by {
                assert(fixed::valid(fixed::hex(id)[i]));
            }
            assert(allocation is Some);
            fixed::equal_bytes(allocation->Some_0@, id);
            assert(suffix@ =~= shortest::text(n));
        }
    }
    let Some(database) = allocation else { return None; };
    let Some(sequence) = number else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key@.take(9) =~= root_bytes());
        assert(key@ =~= key@.take(9) + uuid@ + seq![47u8] + suffix@);
    }
    Some((database, sequence))
}
