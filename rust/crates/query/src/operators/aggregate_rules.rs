//! Small rules of the aggregates: where a distinct argument is looked for, and which answers are NULL.
//!
//! The arguments that a DISTINCT aggregate has seen stand in one index for all groups. [`bucket`] names the group and the
//! hash, and `a_bucket_names_its_group` says that no two groups share one. So a value in one group never hides an equal
//! value in another. Verus area `aggregate_rules` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn bucket_of(group: int, hash: int) -> int { group * 0x1_0000_0000 + hash }

pub proof fn a_bucket_names_its_group(group: int, hash: u32, other: int, other_hash: u32)
    requires bucket_of(group, hash as int) == bucket_of(other, other_hash as int),
    ensures group == other, hash == other_hash,
{
}

} // verus!

/// Where the arguments of `group` with this hash stand. `None` for a group past the numbers that a bucket can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bucket) => bucket == bucket_of(group as int, hash as int),
        None => group > u32::MAX,
    },
))]
pub fn bucket(group: usize, hash: u32) -> Option<u64> {
    let group = group as u64;
    if group > 0xffff_ffff { return None; }
    Some(group * 0x1_0000_0000 + hash as u64)
}

/// Whether so many values have a variance: one is enough for a population, a sample takes two. Then what the sum of the
/// squares is divided by is positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count - (if is_sample { 1int } else { 0 }) > 0),
))]
pub fn has_variance(count: i64, is_sample: bool) -> bool { if is_sample { count > 1 } else { count > 0 } }

/// Whether a list of `len` values is shown. One without values is NULL, only VEC_AGG over no row at all shows it empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (len > 0 || (is_vector && !saw_rows))))]
pub fn shows_list(len: usize, is_vector: bool, saw_rows: bool) -> bool { len > 0 || (is_vector && !saw_rows) }
