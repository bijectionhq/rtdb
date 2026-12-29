#![allow(unexpected_cfgs)]

//! Between which entity ids the rows of a file, a branch and a page lie.
//!
//! A read skips a file, a branch or a page whose bounds hold none of the ids it wants. A bound that is too narrow
//! therefore hides rows from every read. The Verus area `iid_bounds` proves that each bound made here encloses its rows,
//! and that a tree accepted by [`page_placed`] stands in the bounds of every branch above it.

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_storage_encoding::id::Iid;

#[cfg(verus_keep_ghost)]
use crate::trie::partition_step::{digit, iid_digit};
use crate::{iid_native, trie::partition_step::{base4_bucket, compare_base4_path}};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many leading bytes of an `iid` a file's summary records.
pub const IID_PREFIX_BYTES: usize = 4;

#[cfg(verus_keep_ghost)]
verus! {

/// `lower <= id <= upper`.
pub open spec fn between(lower: Seq<u8>, id: Seq<u8>, upper: Seq<u8>) -> bool {
    !lex::before(id, lower) && !lex::before(upper, id)
}

/// The digits of `id` begin with `path`.
pub open spec fn follows(id: Seq<u8>, path: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < path.len() ==> #[trigger] iid_digit(id, i) == path[i] as int
}

pub open spec fn filled_from(id: Seq<u8>, depth: int, fill: int) -> bool {
    forall|i: int| depth <= i < 64 ==> #[trigger] iid_digit(id, i) == fill
}

pub open spec fn is_path(path: Seq<u8>) -> bool {
    path.len() <= 64 && forall|i: int| 0 <= i < path.len() ==> #[trigger] path[i] < 4
}

/// `lower` and `upper` are the least and the greatest id whose digits begin with `path`.
pub open spec fn path_ends(path: Seq<u8>, lower: Seq<u8>, upper: Seq<u8>) -> bool {
    &&& follows(lower, path) && filled_from(lower, path.len() as int, 0)
    &&& follows(upper, path) && filled_from(upper, path.len() as int, 3)
}

/// An id that is nowhere above another is not after it.
pub proof fn nowhere_above(low: Seq<u8>, high: Seq<u8>)
    requires low.len() == high.len(), forall|i: int| 0 <= i < low.len() ==> #[trigger] low[i] <= high[i],
    ensures !lex::before(high, low),
{
    if lex::before(high, low) {
        let i = choose|i: int| #[trigger] lex::shared(high, low, i) && lex::smaller(high, low, i);
        assert(i < low.len());
        assert(low[i] <= high[i]);
    }
}

/// Four digits make a byte.
proof fn digits_make(byte: int)
    requires 0 <= byte < 256,
    ensures
        byte == 64 * digit(byte, 0) + 16 * digit(byte, 1) + 4 * digit(byte, 2) + digit(byte, 3),
        forall|lane: int| 0 <= lane < 4 ==> 0 <= #[trigger] digit(byte, lane) < 4,
{
    assert(byte / 16 == (byte / 4) / 4);
    assert(byte / 64 == (byte / 16) / 4);
    assert(byte / 64 < 4);
    assert(digit(byte, 0) == byte / 64);
    assert(digit(byte, 1) == (byte / 16) % 4);
    assert(digit(byte, 2) == (byte / 4) % 4);
    assert(digit(byte, 3) == byte % 4);
}

/// The four places of a byte, one of which took `bucket`.
proof fn in_lane(out: int, byte: int, lane: int, bucket: int)
    requires
        0 <= lane < 4,
        out / 64 % 4 == if lane == 0 { bucket } else { byte / 64 % 4 },
        out / 16 % 4 == if lane == 1 { bucket } else { byte / 16 % 4 },
        out / 4 % 4 == if lane == 2 { bucket } else { byte / 4 % 4 },
        out % 4 == if lane == 3 { bucket } else { byte % 4 },
    ensures forall|other: int| 0 <= other < 4 ==>
        #[trigger] digit(out, other) == if other == lane { bucket } else { digit(byte, other) },
{
    assert(digit(out, 0) == out / 64 % 4 && digit(byte, 0) == byte / 64 % 4);
    assert(digit(out, 1) == out / 16 % 4 && digit(byte, 1) == byte / 16 % 4);
    assert(digit(out, 2) == out / 4 % 4 && digit(byte, 2) == byte / 4 % 4);
    assert(digit(out, 3) == out % 4 && digit(byte, 3) == byte % 4);
    assert forall|other: int| 0 <= other < 4 implies
        #[trigger] digit(out, other) == if other == lane { bucket } else { digit(byte, other) } by {
        if other == 0 {} else if other == 1 {} else if other == 2 {} else { assert(other == 3); }
    }
}

/// An id with no digit above another's has no byte above the other's.
proof fn digits_order(low: Seq<u8>, high: Seq<u8>)
    requires
        low.len() == 16, high.len() == 16,
        forall|i: int| 0 <= i < 64 ==> #[trigger] iid_digit(low, i) <= iid_digit(high, i),
    ensures !lex::before(high, low),
{
    assert forall|k: int| 0 <= k < 16 implies #[trigger] low[k] <= high[k] by {
        digits_make(low[k] as int);
        digits_make(high[k] as int);
        assert forall|lane: int| 0 <= lane < 4 implies #[trigger] digit(low[k] as int, lane) <= digit(high[k] as int, lane) by {
            let level = 4 * k + lane;
            assert(level / 4 == k && level % 4 == lane);
            assert(iid_digit(low, level) <= iid_digit(high, level));
        }
        assert(digit(low[k] as int, 0) <= digit(high[k] as int, 0));
        assert(digit(low[k] as int, 1) <= digit(high[k] as int, 1));
        assert(digit(low[k] as int, 2) <= digit(high[k] as int, 2));
        assert(digit(low[k] as int, 3) <= digit(high[k] as int, 3));
    }
    nowhere_above(low, high);
}

/// The ends of a path enclose every id that follows it.
pub proof fn a_path_encloses(path: Seq<u8>, id: Seq<u8>, lower: Seq<u8>, upper: Seq<u8>)
    requires
        is_path(path), id.len() == 16, lower.len() == 16, upper.len() == 16,
        path_ends(path, lower, upper), follows(id, path),
    ensures between(lower, id, upper),
{
    assert forall|i: int| 0 <= i < 64 implies
        #[trigger] iid_digit(lower, i) <= iid_digit(id, i) && iid_digit(id, i) <= iid_digit(upper, i) by {
        digits_make(id[i / 4] as int);
        assert(0 <= i % 4 < 4);
        assert(0 <= digit(id[i / 4] as int, i % 4) < 4);
        if i < path.len() {
            assert(iid_digit(id, i) == path[i] as int);
            assert(iid_digit(upper, i) == path[i] as int);
        } else {
            assert(iid_digit(upper, i) == 3);
        }
    }
    digits_order(lower, id);
    digits_order(id, upper);
}

/// The first `depth` digits of the two ids are the same.
pub open spec fn alike(a: Seq<u8>, b: Seq<u8>, depth: int) -> bool {
    forall|i: int| 0 <= i < depth && i < 64 ==> #[trigger] iid_digit(a, i) == iid_digit(b, i)
}

/// An id between two ids that begin with the same bytes begins with them too.
proof fn between_equal_bytes(lower: Seq<u8>, id: Seq<u8>, upper: Seq<u8>, same: int, upto: int)
    requires
        lower.len() == 16, id.len() == 16, upper.len() == 16, between(lower, id, upper),
        0 <= upto <= same <= 16, forall|k: int| 0 <= k < same ==> #[trigger] lower[k] == upper[k],
    ensures forall|k: int| 0 <= k < upto ==> #[trigger] id[k] == lower[k],
    decreases upto,
{
    if upto > 0 {
        let k = upto - 1;
        between_equal_bytes(lower, id, upper, same, k);
        assert(lex::shared(id, lower, k));
        assert(lex::shared(upper, id, k));
        if id[k] != lower[k] {
            assert(lower[k] == upper[k]);
            lex::first_difference(id, lower, k);
            lex::first_difference(upper, id, k);
        }
    }
}

/// The ends of a path enclose no id beside those that follow it.
pub proof fn the_ends_enclose_their_path_alone(path: Seq<u8>, id: Seq<u8>, lower: Seq<u8>, upper: Seq<u8>)
    requires
        is_path(path), id.len() == 16, lower.len() == 16, upper.len() == 16,
        path_ends(path, lower, upper), between(lower, id, upper),
    ensures follows(id, path),
{
    let whole = path.len() as int / 4;
    let rest = path.len() as int % 4;
    assert forall|k: int| 0 <= k < whole implies #[trigger] lower[k] == upper[k] by {
        digits_make(lower[k] as int);
        digits_make(upper[k] as int);
        assert forall|lane: int| 0 <= lane < 4 implies #[trigger] digit(lower[k] as int, lane) == digit(upper[k] as int, lane) by {
            let i = 4 * k + lane;
            assert(i / 4 == k && i % 4 == lane && i < path.len());
            assert(iid_digit(lower, i) == path[i] as int);
            assert(iid_digit(upper, i) == path[i] as int);
        }
        assert(digit(lower[k] as int, 0) == digit(upper[k] as int, 0));
        assert(digit(lower[k] as int, 1) == digit(upper[k] as int, 1));
        assert(digit(lower[k] as int, 2) == digit(upper[k] as int, 2));
        assert(digit(lower[k] as int, 3) == digit(upper[k] as int, 3));
    }
    between_equal_bytes(lower, id, upper, whole, whole);
    if rest > 0 {
        assert(whole < 16);
        assert(lex::shared(id, lower, whole));
        assert(lex::shared(upper, id, whole));
        if id[whole] != lower[whole] { lex::first_difference(id, lower, whole); }
        if id[whole] != upper[whole] { lex::first_difference(upper, id, whole); }
        assert(lower[whole] <= id[whole] <= upper[whole]);
        digits_make(lower[whole] as int);
        digits_make(id[whole] as int);
        digits_make(upper[whole] as int);
        assert forall|lane: int| 0 <= lane < 4 implies
            #[trigger] digit(lower[whole] as int, lane) == (if lane < rest { path[4 * whole + lane] as int } else { 0 })
            && digit(upper[whole] as int, lane) == (if lane < rest { path[4 * whole + lane] as int } else { 3 }) by {
            let i = 4 * whole + lane;
            assert(i / 4 == whole && i % 4 == lane);
            assert(iid_digit(lower, i) == digit(lower[whole] as int, lane));
            assert(iid_digit(upper, i) == digit(upper[whole] as int, lane));
        }
        assert(digit(lower[whole] as int, 0) == path[4 * whole] as int);
        assert(digit(lower[whole] as int, 1) == digit(upper[whole] as int, 1) || rest <= 1);
        assert(digit(lower[whole] as int, 2) == digit(upper[whole] as int, 2) || rest <= 2);
        assert(digit(lower[whole] as int, 3) == 0 && digit(upper[whole] as int, 3) == 3);
        assert(digit(id[whole] as int, 0) == digit(lower[whole] as int, 0));
        assert(rest > 1 ==> digit(id[whole] as int, 1) == digit(lower[whole] as int, 1));
        assert(rest > 2 ==> digit(id[whole] as int, 2) == digit(lower[whole] as int, 2));
    }
    assert forall|i: int| 0 <= i < path.len() implies #[trigger] iid_digit(id, i) == path[i] as int by {
        assert(iid_digit(lower, i) == path[i] as int);
        if i / 4 < whole {
            assert(id[i / 4] == lower[i / 4]);
        } else {
            let lane = i % 4;
            assert(i / 4 == whole && lane < rest);
            assert(lane == 0 || lane == 1 || lane == 2);
            assert(digit(id[whole] as int, lane) == digit(lower[whole] as int, lane));
        }
    }
}

/// The ends of a branch enclose the ends of every path below it.
pub proof fn a_branch_encloses(branch: Seq<u8>, path: Seq<u8>, outer: (Seq<u8>, Seq<u8>), inner: (Seq<u8>, Seq<u8>))
    requires
        is_path(path), branch.len() <= path.len(), branch == path.take(branch.len() as int),
        outer.0.len() == 16, outer.1.len() == 16, inner.0.len() == 16, inner.1.len() == 16,
        path_ends(branch, outer.0, outer.1), path_ends(path, inner.0, inner.1),
    ensures !lex::before(inner.0, outer.0), !lex::before(outer.1, inner.1),
{
    assert forall|i: int| 0 <= i < branch.len() implies branch[i] == path[i] && #[trigger] branch[i] < 4 by {
        assert(branch[i] == path.take(branch.len() as int)[i]);
    }
    assert forall|i: int| 0 <= i < branch.len() implies #[trigger] iid_digit(inner.0, i) == branch[i] as int by {
        assert(iid_digit(inner.0, i) == path[i] as int);
        assert(branch[i] < 4);
    }
    assert forall|i: int| 0 <= i < branch.len() implies #[trigger] iid_digit(inner.1, i) == branch[i] as int by {
        assert(iid_digit(inner.1, i) == path[i] as int);
        assert(branch[i] < 4);
    }
    a_path_encloses(branch, inner.0, outer.0, outer.1);
    a_path_encloses(branch, inner.1, outer.0, outer.1);
}

}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn pow4(depth: nat) -> nat
    decreases depth,
{
    if depth == 0 { 1 } else { 4 * pow4((depth - 1) as nat) }
}

/// The number that the digits of `path` write.
#[verifier::opaque]
pub open spec fn numbered(path: Seq<u8>) -> int
    decreases path.len(),
{
    if path.len() == 0 { 0 } else { 4 * numbered(path.drop_last()) + path.last() as int }
}

/// `paths` are all paths of `depth` digits, each at its number.
pub open spec fn all_paths(paths: Seq<Vec<u8>>, depth: nat) -> bool {
    &&& paths.len() == pow4(depth)
    &&& forall|i: int| 0 <= i < paths.len() ==>
        (#[trigger] paths[i])@.len() == depth && is_path(paths[i]@) && numbered(paths[i]@) == i
}

proof fn without_its_end(path: Seq<u8>)
    requires is_path(path), path.len() > 0,
    ensures is_path(path.drop_last()), path.last() < 4,
{
    assert(path[path.len() - 1] < 4);
    assert forall|i: int| 0 <= i < path.len() - 1 implies #[trigger] path.drop_last()[i] < 4 by { assert(path[i] < 4); }
}

proof fn numbered_below(path: Seq<u8>)
    requires is_path(path),
    ensures 0 <= numbered(path) < pow4(path.len()),
    decreases path.len(),
{
    reveal(numbered);
    if path.len() > 0 {
        without_its_end(path);
        numbered_below(path.drop_last());
    }
}

proof fn one_number_one_path(a: Seq<u8>, b: Seq<u8>)
    requires is_path(a), is_path(b), a.len() == b.len(), numbered(a) == numbered(b),
    ensures a == b,
    decreases a.len(),
{
    if a.len() > 0 {
        without_its_end(a);
        without_its_end(b);
        assert(a.last() == b.last() && numbered(a.drop_last()) == numbered(b.drop_last())) by { reveal(numbered); }
        one_number_one_path(a.drop_last(), b.drop_last());
        assert(a =~= a.drop_last().push(a.last()));
        assert(b =~= b.drop_last().push(b.last()));
    } else {
        assert(a =~= b);
    }
}

/// Each id follows one of all paths of one length, and no other one.
pub proof fn one_path_of_each_id(paths: Seq<Vec<u8>>, depth: nat, id: Seq<u8>)
    requires depth <= 64, id.len() == 16, all_paths(paths, depth),
    ensures
        exists|i: int| 0 <= i < paths.len() && follows(id, (#[trigger] paths[i])@),
        forall|i: int, j: int| 0 <= i < paths.len() && 0 <= j < paths.len()
            && follows(id, (#[trigger] paths[i])@) && follows(id, (#[trigger] paths[j])@) ==> i == j,
{
    let own = Seq::new(depth, |i: int| iid_digit(id, i) as u8);
    assert forall|i: int| 0 <= i < depth implies #[trigger] own[i] < 4 && own[i] as int == iid_digit(id, i) by {
        digits_make(id[i / 4] as int);
        assert(0 <= i % 4 < 4);
        assert(0 <= digit(id[i / 4] as int, i % 4) < 4);
    }
    numbered_below(own);
    let at = numbered(own);
    one_number_one_path(own, paths[at]@);
    assert(follows(id, paths[at]@)) by {
        assert forall|i: int| 0 <= i < depth implies #[trigger] iid_digit(id, i) == paths[at]@[i] as int by {
            assert(own[i] as int == iid_digit(id, i));
        }
    }
    assert forall|i: int, j: int| 0 <= i < paths.len() && 0 <= j < paths.len()
        && follows(id, (#[trigger] paths[i])@) && follows(id, (#[trigger] paths[j])@) implies i == j by {
        assert forall|k: int| 0 <= k < depth implies paths[i]@[k] == paths[j]@[k] by {
            assert(iid_digit(id, k) == paths[i]@[k] as int);
            assert(iid_digit(id, k) == paths[j]@[k] as int);
        }
        assert(paths[i]@ =~= paths[j]@);
    }
}

}

/// The path of `depth` digits that writes `number`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth <= 64,
    ensures out@.len() == depth, is_path(out@), number < pow4(depth as nat) ==> numbered(out@) == number,
    decreases depth,
))]
fn path_of(number: usize, depth: usize) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(numbered); }
    if depth == 0 { return Vec::new(); }
    let mut path = path_of(number / 4, depth - 1);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost above = path@; }
    path.push((number % 4) as u8);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(path@.drop_last() =~= above);
        assert forall|i: int| 0 <= i < path@.len() implies #[trigger] path@[i] < 4 by {
            if i < above.len() { assert(path@[i] == above[i]); }
        }
    }
    path
}

/// All paths of `depth` digits in the order of the ids that follow them. Each id follows one of them and no other one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth <= 4,
    ensures all_paths(out@, depth as nat),
))]
pub fn paths_of_length(depth: u8) -> Vec<Vec<u8>> {
    let count = match depth { 0 => 1, 1 => 4, 2 => 16, 3 => 64, _ => 256usize };
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_with_fuel(pow4, 5);
        assert(count == pow4(depth as nat));
    }
    let mut paths: Vec<Vec<u8>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            depth <= 4, paths@.len() <= count, count == pow4(depth as nat),
            forall|i: int| 0 <= i < paths@.len() ==>
                (#[trigger] paths@[i])@.len() == depth && is_path(paths@[i]@) && numbered(paths@[i]@) == i,
        decreases count - paths@.len(),
    ))]
    while paths.len() < count {
        let path = path_of(paths.len(), depth as usize);
        paths.push(path);
    }
    paths
}

/// `byte` with the base-four digit `bucket` in the place `lane`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lane < 4, bucket < 4,
    ensures forall|other: int| 0 <= other < 4 ==>
        #[trigger] digit(out as int, other) == if other == lane { bucket as int } else { digit(byte as int, other) },
))]
fn with_digit(byte: u8, lane: usize, bucket: u8) -> u8 {
    match lane {
        0 => {
            let out = (byte & 63u8) | (bucket << 6usize);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((byte & 63u8) | (bucket << 6usize)) / 64u8 % 4u8 == bucket) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 63u8) | (bucket << 6usize)) / 16u8 % 4u8 == byte / 16u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 63u8) | (bucket << 6usize)) / 4u8 % 4u8 == byte / 4u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 63u8) | (bucket << 6usize)) % 4u8 == byte % 4u8) by (bit_vector) requires bucket < 4u8;
                in_lane(out as int, byte as int, 0, bucket as int);
            }
            out
        }
        1 => {
            let out = (byte & 207u8) | (bucket << 4usize);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((byte & 207u8) | (bucket << 4usize)) / 64u8 % 4u8 == byte / 64u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 207u8) | (bucket << 4usize)) / 16u8 % 4u8 == bucket) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 207u8) | (bucket << 4usize)) / 4u8 % 4u8 == byte / 4u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 207u8) | (bucket << 4usize)) % 4u8 == byte % 4u8) by (bit_vector) requires bucket < 4u8;
                in_lane(out as int, byte as int, 1, bucket as int);
            }
            out
        }
        2 => {
            let out = (byte & 243u8) | (bucket << 2usize);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((byte & 243u8) | (bucket << 2usize)) / 64u8 % 4u8 == byte / 64u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 243u8) | (bucket << 2usize)) / 16u8 % 4u8 == byte / 16u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 243u8) | (bucket << 2usize)) / 4u8 % 4u8 == bucket) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 243u8) | (bucket << 2usize)) % 4u8 == byte % 4u8) by (bit_vector) requires bucket < 4u8;
                in_lane(out as int, byte as int, 2, bucket as int);
            }
            out
        }
        _ => {
            let out = (byte & 252u8) | bucket;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((byte & 252u8) | bucket) / 64u8 % 4u8 == byte / 64u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 252u8) | bucket) / 16u8 % 4u8 == byte / 16u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 252u8) | bucket) / 4u8 % 4u8 == byte / 4u8 % 4u8) by (bit_vector) requires bucket < 4u8;
                assert(((byte & 252u8) | bucket) % 4u8 == bucket) by (bit_vector) requires bucket < 4u8;
                in_lane(out as int, byte as int, 3, bucket as int);
            }
            out
        }
    }
}

/// `id` with the base-four digit `bucket` at `depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < 64, bucket < 4,
    ensures forall|i: int| 0 <= i < 64 ==>
        #[trigger] iid_digit(out@, i) == if i == depth { bucket as int } else { iid_digit(id@, i) },
))]
fn with_bucket(id: [u8; 16], depth: usize, bucket: u8) -> [u8; 16] {
    let mut out = id;
    let at = depth / 4;
    let byte = with_digit(id[at], depth % 4, bucket);
    out[at] = byte;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < 64 implies
            #[trigger] iid_digit(out@, i) == if i == depth { bucket as int } else { iid_digit(id@, i) } by {
            assert(0 <= i % 4 < 4);
            if i / 4 == at {
                assert(out@[i / 4] == byte);
                assert(digit(byte as int, i % 4)
                    == if i % 4 == depth % 4 { bucket as int } else { digit(id@[at as int] as int, i % 4) });
            } else {
                assert(out@[i / 4] == id@[i / 4]);
            }
        }
    }
    out
}

/// The least and the greatest id whose digits begin with `path`; `None` where it is no path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == is_path(path@),
        out matches Some(ends) ==> path_ends(path@, ends.0@, ends.1@),
))]
pub(crate) fn path_bounds(path: &[u8]) -> Option<([u8; 16], [u8; 16])> {
    if path.len() > 64 { return None; }
    let mut lower = [0u8; 16];
    let mut upper = [255u8; 16];
    let mut depth = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        digits_make(0);
        digits_make(255);
        assert forall|i: int| 0 <= i < 64 implies #[trigger] iid_digit(lower@, i) == 0 by {
            assert(lower@[i / 4] == 0);
            assert(0 <= i % 4 < 4);
            assert(digit(0, i % 4) == 0);
        }
        assert forall|i: int| 0 <= i < 64 implies #[trigger] iid_digit(upper@, i) == 3 by {
            assert(upper@[i / 4] == 255);
            assert(0 <= i % 4 < 4);
            assert(digit(255, i % 4) == 3);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            depth <= path@.len() <= 64,
            forall|i: int| 0 <= i < depth ==> #[trigger] path@[i] < 4,
            forall|i: int| 0 <= i < depth ==> #[trigger] iid_digit(lower@, i) == path@[i] as int,
            forall|i: int| 0 <= i < depth ==> #[trigger] iid_digit(upper@, i) == path@[i] as int,
            filled_from(lower@, depth as int, 0),
            filled_from(upper@, depth as int, 3),
        decreases path@.len() - depth,
    ))]
    while depth < path.len() {
        let bucket = path[depth];
        if bucket > 3 { return None; }
        lower = with_bucket(lower, depth, bucket);
        upper = with_bucket(upper, depth, bucket);
        depth += 1;
    }
    Some((lower, upper))
}

/// The ends of the branch that takes the digit `bucket` below the path of `depth` digits whose ends are `ends`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < 64, bucket < 4,
    ensures forall|path: Seq<u8>| path.len() == depth && #[trigger] path_ends(path, ends.0@, ends.1@)
        ==> path_ends(path.push(bucket), out.0@, out.1@),
))]
pub fn child_ends(ends: ([u8; 16], [u8; 16]), depth: usize, bucket: u8) -> ([u8; 16], [u8; 16]) {
    let lower = with_bucket(ends.0, depth, bucket);
    let upper = with_bucket(ends.1, depth, bucket);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|path: Seq<u8>| path.len() == depth && #[trigger] path_ends(path, ends.0@, ends.1@)
            implies path_ends(path.push(bucket), lower@, upper@) by {
            let child = path.push(bucket);
            assert forall|i: int| 0 <= i < child.len() implies #[trigger] iid_digit(lower@, i) == child[i] as int by {
                if i < depth { assert(iid_digit(ends.0@, i) == path[i] as int && child[i] == path[i]); }
            }
            assert forall|i: int| 0 <= i < child.len() implies #[trigger] iid_digit(upper@, i) == child[i] as int by {
                if i < depth { assert(iid_digit(ends.1@, i) == path[i] as int && child[i] == path[i]); }
            }
            assert forall|i: int| child.len() <= i < 64 implies #[trigger] iid_digit(lower@, i) == 0 by {
                assert(iid_digit(ends.0@, i) == 0);
            }
            assert forall|i: int| child.len() <= i < 64 implies #[trigger] iid_digit(upper@, i) == 3 by {
                assert(iid_digit(ends.1@, i) == 3);
            }
        }
    }
    (lower, upper)
}

/// The least and the greatest id with the first `depth` digits of `id`. From 64 on that is `id` alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        between(out.0@, id@, out.1@),
        forall|other: Seq<u8>| other.len() == 16 && #[trigger] between(out.0@, other, out.1@) ==> alike(id@, other, depth as int),
))]
pub fn branch_ends(id: &[u8; 16], depth: usize) -> ([u8; 16], [u8; 16]) {
    let mut path: Vec<u8> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            path@.len() <= depth, path@.len() <= 64, is_path(path@), follows(id@, path@),
        decreases 64 - path@.len(),
    ))]
    while path.len() < depth && path.len() < 64 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = path@; }
        let Some(bucket) = base4_bucket(id, path.len()) else { return (*id, *id); };
        path.push(bucket);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < path@.len() implies #[trigger] iid_digit(id@, i) == path@[i] as int by {
                if i < before.len() { assert(path@[i] == before[i]); }
            }
            assert forall|i: int| 0 <= i < path@.len() implies #[trigger] path@[i] < 4 by {
                if i < before.len() { assert(path@[i] == before[i]); }
            }
        }
    }
    let ends = match path_bounds(path.as_slice()) { Some(ends) => ends, None => (*id, *id) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(path_ends(path@, ends.0@, ends.1@));
        a_path_encloses(path@, id@, ends.0@, ends.1@);
        assert forall|other: Seq<u8>| other.len() == 16 && #[trigger] between(ends.0@, other, ends.1@)
            implies alike(id@, other, depth as int) by {
            the_ends_enclose_their_path_alone(path@, other, ends.0@, ends.1@);
            assert forall|i: int| 0 <= i < depth && i < 64 implies #[trigger] iid_digit(id@, i) == iid_digit(other, i) by {
                assert(iid_digit(id@, i) == path@[i] as int);
                assert(iid_digit(other, i) == path@[i] as int);
            }
        }
    }
    ends
}

/// Whether the digits of `id` begin with `path`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires path@.len() <= 64, ensures out == follows(id@, path@)))]
pub(crate) fn in_path(id: &[u8; 16], path: &[u8]) -> bool {
    matches!(compare_base4_path(id, path), std::cmp::Ordering::Equal)
}

/// Whether every row of a page stands where a reader looks for it: under `part`, the partition its file is named by, and
/// between the ends of `path`, its place in the page tree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> is_path(part@) && is_path(path@),
        out ==> forall|i: int| 0 <= i < ids@.len() ==> follows((#[trigger] ids@[i])@, part@),
        out ==> forall|i: int, lower: Seq<u8>, upper: Seq<u8>| 0 <= i < ids@.len()
            && #[trigger] path_ends(path@, lower, upper) && lower.len() == 16 && upper.len() == 16
            ==> between(lower, (#[trigger] ids@[i])@, upper),
))]
pub(crate) fn page_placed(part: &[u8], path: &[u8], ids: &[[u8; 16]]) -> bool {
    let Some((lower, upper)) = path_bounds(path) else { return false; };
    if path_bounds(part).is_none() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ids@.len(), is_path(part@), is_path(path@), path_ends(path@, lower@, upper@),
            forall|j: int| 0 <= j < i ==> follows((#[trigger] ids@[j])@, part@),
            forall|j: int| 0 <= j < i ==> between(lower@, (#[trigger] ids@[j])@, upper@),
        decreases ids@.len() - i,
    ))]
    while i < ids.len() {
        let id = &ids[i];
        if iid_native::before(id, &lower) || iid_native::before(&upper, id) || !in_path(id, part) { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int, low: Seq<u8>, high: Seq<u8>| 0 <= j < ids@.len()
            && #[trigger] path_ends(path@, low, high) && low.len() == 16 && high.len() == 16
            implies between(low, (#[trigger] ids@[j])@, high) by {
            assert(path@ =~= path@.take(path@.len() as int));
            a_branch_encloses(path@, path@, (low, high), (lower@, upper@));
            lex::chained(low, lower@, ids@[j]@);
            lex::chained(ids@[j]@, upper@, high);
        }
    }
    true
}

/// The ids whose first bytes are `prefix` begin or end here, by `fill`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == if i < 4 { prefix@[i] } else { fill },
))]
fn padded(prefix: [u8; IID_PREFIX_BYTES], fill: u8) -> [u8; 16] {
    let mut out = [fill; 16];
    out[0] = prefix[0];
    out[1] = prefix[1];
    out[2] = prefix[2];
    out[3] = prefix[3];
    out
}

/// The first bytes of `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|i: int| 0 <= i < 4 ==> #[trigger] out@[i] == id@[i]))]
fn prefix_of(id: &[u8; 16]) -> [u8; IID_PREFIX_BYTES] {
    let mut out = [0u8; IID_PREFIX_BYTES];
    out[0] = id[0];
    out[1] = id[1];
    out[2] = id[2];
    out[3] = id[3];
    out
}

/// The `iid` range a file's summary records, each end cut to its first [`IID_PREFIX_BYTES`].
/// The catalog holds a file's descriptor, so it holds only these prefixes; the full `iid`s stay in the sealed meta file.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IidPrefixRange {
    first: [u8; IID_PREFIX_BYTES],
    last: [u8; IID_PREFIX_BYTES],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn pads(id: Seq<u8>, prefix: Seq<u8>, fill: u8) -> bool {
    id.len() == 16 && forall|i: int| 0 <= i < 16 ==> #[trigger] id[i] == if i < 4 { prefix[i] } else { fill }
}

impl IidPrefixRange {
    /// Whether a file of this range may hold `id`.
    pub closed spec fn encloses(self, id: Seq<u8>) -> bool {
        forall|lower: Seq<u8>, upper: Seq<u8>| #[trigger] self.ends(lower, upper) ==> between(lower, id, upper)
    }

    /// Whether `lower` and `upper` are the least and the greatest id the prefixes admit.
    pub closed spec fn ends(self, lower: Seq<u8>, upper: Seq<u8>) -> bool {
        pads(lower, self.first@, 0) && pads(upper, self.last@, 255)
    }

    pub closed spec fn named(self) -> (Seq<u8>, Seq<u8>) { (self.first@, self.last@) }
}

/// What a file records of the ids of its rows; a file without a row records nothing.
pub open spec fn records(range: Option<IidPrefixRange>, id: Seq<u8>) -> bool {
    range matches Some(range) && range.encloses(id)
}

/// A padded prefix is one id.
proof fn one_padding(a: Seq<u8>, b: Seq<u8>, prefix: Seq<u8>, fill: u8)
    requires pads(a, prefix, fill), pads(b, prefix, fill),
    ensures a == b,
{
    assert(a =~= b);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IidPrefixRange {
    /// The range of a file holding the `iid`s `a` and `b` and none outside them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Seq<u8>| (between(a.0@, id, b.0@) || between(b.0@, id, a.0@)) ==> #[trigger] out.encloses(id),
    ))]
    pub fn covering(a: Iid, b: Iid) -> Self {
        let (lowest, highest) = if iid_native::before(&b.0, &a.0) { (b.0, a.0) } else { (a.0, b.0) };
        let out = Self { first: prefix_of(&lowest), last: prefix_of(&highest) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|id: Seq<u8>| between(a.0@, id, b.0@) || between(b.0@, id, a.0@) implies #[trigger] out.encloses(id) by {
                lex::order(a.0@, b.0@);
                if between(a.0@, id, b.0@) { lex::chained(a.0@, id, b.0@); } else { lex::chained(b.0@, id, a.0@); }
                assert(between(lowest@, id, highest@));
                assert forall|lower: Seq<u8>, upper: Seq<u8>|
                    #[trigger] out.ends(lower, upper)
                    implies between(lower, id, upper) by {
                    nowhere_above(lower, lowest@);
                    nowhere_above(highest@, upper);
                    lex::chained(lower, lowest@, id);
                    lex::chained(id, highest@, upper);
                }
            }
        }
        out
    }

    /// The range of the rows `ids`, in any order; `None` for no row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is None) == (ids@.len() == 0),
            forall|i: int| 0 <= i < ids@.len() ==> records(out, (#[trigger] ids@[i])@),
    ))]
    pub(crate) fn of(ids: &[[u8; 16]]) -> Option<Self> {
        if ids.is_empty() { return None; }
        let mut lowest = ids[0];
        let mut highest = ids[0];
        let mut i = 1usize;
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(lowest@, lowest@); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= i <= ids@.len(),
                forall|j: int| 0 <= j < i ==> between(lowest@, (#[trigger] ids@[j])@, highest@),
            decreases ids@.len() - i,
        ))]
        while i < ids.len() {
            let id = ids[i];
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = (lowest@, highest@); }
            if iid_native::before(&id, &lowest) { lowest = id; }
            if iid_native::before(&highest, &id) { highest = id; }
            #[cfg(verus_keep_ghost)]
            proof! {
                lex::order(id@, id@);
                lex::order(id@, held.0);
                lex::order(id@, held.1);
                assert forall|j: int| 0 <= j < i + 1 implies between(lowest@, (#[trigger] ids@[j])@, highest@) by {
                    if j < i {
                        lex::chained(lowest@, held.0, ids@[j]@);
                        lex::chained(ids@[j]@, held.1, highest@);
                    } else {
                        assert(between(held.0, ids@[0]@, held.1));
                        lex::chained(held.0, ids@[0]@, held.1);
                    }
                }
            }
            i += 1;
        }
        let out = Self::covering(Iid(lowest), Iid(highest));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|j: int| 0 <= j < ids@.len() implies records(Some(out), (#[trigger] ids@[j])@) by {
                assert(between(lowest@, ids@[j]@, highest@));
            }
        }
        Some(out)
    }

    /// The range whose ends are the prefixes `first` and `last`; `None` when `first` is above `last`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(range) ==> range.named() == (first@, last@),
            forall|low: Seq<u8>, high: Seq<u8>| #[trigger] pads(low, first@, 0) && #[trigger] pads(high, last@, 0)
                ==> (out is None) == lex::before(high, low),
    ))]
    pub fn from_prefixes(first: [u8; IID_PREFIX_BYTES], last: [u8; IID_PREFIX_BYTES]) -> Option<Self> {
        let (lowest, highest) = (padded(first, 0), padded(last, 0));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|low: Seq<u8>, high: Seq<u8>| #[trigger] pads(low, first@, 0) && #[trigger] pads(high, last@, 0)
                implies low == lowest@ && high == highest@ by {
                one_padding(low, lowest@, first@, 0);
                one_padding(high, highest@, last@, 0);
            }
        }
        if iid_native::before(&highest, &lowest) { None } else { Some(Self { first, last }) }
    }

    /// The prefixes of the range's lowest and highest `iid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0@, out.1@) == self.named()))]
    pub fn prefixes(self) -> ([u8; IID_PREFIX_BYTES], [u8; IID_PREFIX_BYTES]) { (self.first, self.last) }

    /// The range of the rows of both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Seq<u8>| (self.encloses(id) || other.encloses(id)) ==> #[trigger] out.encloses(id),
    ))]
    pub fn join(self, other: Self) -> Self {
        let (here, there) = (self.bounds(), other.bounds());
        let first = if iid_native::before(&there.0.0, &here.0.0) { other.first } else { self.first };
        let last = if iid_native::before(&here.1.0, &there.1.0) { other.last } else { self.last };
        let out = Self { first, last };
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::order(here.0.0@, there.0.0@);
            lex::order(here.1.0@, there.1.0@);
            lex::order(here.0.0@, here.0.0@);
            lex::order(here.1.0@, here.1.0@);
            lex::order(there.0.0@, there.0.0@);
            lex::order(there.1.0@, there.1.0@);
            assert forall|id: Seq<u8>| self.encloses(id) || other.encloses(id) implies #[trigger] out.encloses(id) by {
                let held = if self.encloses(id) { (here.0.0@, here.1.0@) } else { (there.0.0@, there.1.0@) };
                assert(between(held.0, id, held.1));
                assert forall|lower: Seq<u8>, upper: Seq<u8>|
                    #[trigger] out.ends(lower, upper)
                    implies between(lower, id, upper) by {
                    if first@ == other.first@ { one_padding(lower, there.0.0@, other.first@, 0); }
                    else { one_padding(lower, here.0.0@, self.first@, 0); }
                    if last@ == other.last@ { one_padding(upper, there.1.0@, other.last@, 255); }
                    else { one_padding(upper, here.1.0@, self.last@, 255); }
                    if first@ == self.first@ { one_padding(lower, here.0.0@, self.first@, 0); }
                    if last@ == self.last@ { one_padding(upper, here.1.0@, self.last@, 255); }
                    assert(!lex::before(here.0.0@, lower) && !lex::before(there.0.0@, lower));
                    assert(!lex::before(upper, here.1.0@) && !lex::before(upper, there.1.0@));
                    lex::chained(lower, held.0, id);
                    lex::chained(id, held.1, upper);
                }
            }
        }
        out
    }

    /// What a file records once a page is added, where `None` is no row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Seq<u8>| (records(held, id) || records(page, id)) ==> #[trigger] records(out, id),
    ))]
    pub(crate) fn joined(held: Option<Self>, page: Option<Self>) -> Option<Self> {
        match (held, page) {
            (Some(held), Some(page)) => Some(held.join(page)),
            (Some(held), None) => Some(held),
            (None, page) => page,
        }
    }

    /// Whether a file of this range may hold `iid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.encloses(iid.0@)))]
    pub fn may_hold(self, iid: Iid) -> bool {
        let (lower, upper) = self.bounds();
        #[cfg(verus_keep_ghost)]
        proof! {
            if between(lower.0@, iid.0@, upper.0@) {
                assert forall|low: Seq<u8>, high: Seq<u8>|
                    #[trigger] self.ends(low, high)
                    implies between(low, iid.0@, high) by {
                    one_padding(low, lower.0@, self.first@, 0);
                    one_padding(high, upper.0@, self.last@, 255);
                }
            }
        }
        !iid_native::before(&iid.0, &lower.0) && !iid_native::before(&upper.0, &iid.0)
    }

    /// The widest inclusive `iid` bounds the prefixes admit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.ends(out.0.0@, out.1.0@),
            forall|id: Seq<u8>| #[trigger] self.encloses(id) ==> between(out.0.0@, id, out.1.0@),
    ))]
    pub fn bounds(self) -> (Iid, Iid) {
        let lower = padded(self.first, 0);
        let upper = padded(self.last, 255);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.ends(lower@, upper@)); }
        (Iid(lower), Iid(upper))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_is_built_from_ordered_prefixes_and_gives_them_back() {
        let range = IidPrefixRange::from_prefixes([2; IID_PREFIX_BYTES], [9; IID_PREFIX_BYTES]).unwrap();
        assert_eq!(range.prefixes(), ([2; IID_PREFIX_BYTES], [9; IID_PREFIX_BYTES]));
        assert_eq!(range, IidPrefixRange::covering(Iid([9; 16]), Iid([2; 16])));
        assert_eq!(range, IidPrefixRange::of(&[[4; 16], [9; 16], [2; 16], [5; 16]]).unwrap());
        assert_eq!(IidPrefixRange::of(&[]), None);
        assert_eq!(IidPrefixRange::from_prefixes([9; IID_PREFIX_BYTES], [2; IID_PREFIX_BYTES]), None);
        assert!(IidPrefixRange::from_prefixes([7; IID_PREFIX_BYTES], [7; IID_PREFIX_BYTES]).is_some());
    }

    #[test]
    fn the_ends_of_a_path_hold_what_follows_it_and_nothing_beside_it() {
        assert_eq!(path_bounds(&[]), Some(([0; 16], [255; 16])));
        assert_eq!(path_bounds(&[4]), None);
        assert_eq!(path_bounds(&[0; 65]), None);
        assert_eq!(path_bounds(&[3; 64]), Some(([255; 16], [255; 16])));
        // 0b01_10_11_00, 0b10_xx_xx_xx
        let path = [1, 2, 3, 0, 2];
        let (lower, upper) = path_bounds(&path).unwrap();
        assert_eq!((lower[0], lower[1], lower[2]), (0b0110_1100, 0b1000_0000, 0));
        assert_eq!((upper[0], upper[1], upper[2]), (0b0110_1100, 0b1011_1111, 255));
        for first in 0..=255 {
            for second in 0..=255 {
                let mut id = [90; 16];
                (id[0], id[1]) = (first, second);
                assert_eq!(in_path(&id, &path), lower <= id && id <= upper);
            }
        }
    }

    #[test]
    fn the_ids_of_a_branch_share_its_digits() {
        let id: [u8; 16] = std::array::from_fn(|at| (at as u8).wrapping_mul(37) ^ 0x5a);
        let number = u128::from_be_bytes(id);
        for depth in 0..=66 {
            let below = u32::try_from(2 * depth).ok().and_then(|bits| u128::MAX.checked_shr(bits)).unwrap_or(0);
            let ends = ((number & !below).to_be_bytes(), (number | below).to_be_bytes());
            assert_eq!(branch_ends(&id, depth), ends, "depth {depth}");
        }
    }

    #[test]
    fn a_page_is_refused_when_one_row_stands_elsewhere() {
        let rows = [[0x40; 16], [0x7f; 16]];
        assert!(page_placed(&[], &[], &rows) && page_placed(&[], &[1], &rows) && page_placed(&[1], &[], &rows));
        assert!(!page_placed(&[], &[1, 0], &rows), "the second row stands under another child");
        assert!(!page_placed(&[1, 0], &[], &rows), "the second row is no row of the partition");
        assert!(page_placed(&[], &[2], &[]), "a page without a row stands anywhere");
        assert!(!page_placed(&[4], &[], &[]));
    }
}
