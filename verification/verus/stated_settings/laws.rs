//! A setting is obeyed as it is written, or refused.

use super::setting_step::*;
use vstd::prelude::*;

verus! {

/// SETTING-1: a stated size is never passed over for a ratio, and a positive size that stands alone is taken.
fn a_stated_size_is_taken_or_refused(bytes: i64, ratio_stated: bool) -> (out: Result<Option<u64>, SizeFault>)
    ensures
        out matches Ok(size) ==> (size is Some) && (size->0) as int == bytes as int,
        bytes > 0 && !ratio_stated ==> (out is Ok),
{
    cache_size(Some(bytes), ratio_stated)
}

/// SETTING-2: a cache that leaves room is taken, and what is left with the cache is the whole limit.
fn a_cache_that_fits_is_taken(limit: usize, cache: usize) -> (out: Result<usize, ShareFault>)
    requires
        0 < cache < limit,
    ensures
        out matches Ok(execution) && cache + execution == limit,
{
    execution_share(limit, cache)
}

/// SETTING-3: a limit that is raised by what was told to be missing lacks nothing.
fn what_is_missing_closes_the_gap(needed: usize, limit: usize) {
    if let Some(missing) = missing_bytes(needed, limit) {
        let after = missing_bytes(needed, limit + missing);
        assert(after is None);
    }
}

/// SETTING-4: no section is taken that holds a setting which its mode does not read.
fn a_taken_section_is_read_whole(stated: Analytical) -> (taken: bool)
    ensures
        taken && (stated.memory_bytes is Some) ==> stated.reader && stated.memory_bytes->0 > 0,
        taken && (stated.slices is Some) ==> !stated.reader && stated.slices->0 > 0,
        taken && stated.endpoints ==> !stated.reader,
{
    let fault = analytical_fault(stated);
    proof {
        if fault is None {
            assert(!faulty(AnalyticalFault::NoMemory, stated));
            assert(!faulty(AnalyticalFault::NoSlices, stated));
            assert(!faulty(AnalyticalFault::MemoryOfNoReader, stated));
            assert(!faulty(AnalyticalFault::ReaderDealsSlices, stated));
        }
    }
    fault.is_none()
}

/// SETTING-5: a section that says only its mode is taken, so no refusal is for nothing.
fn a_plain_section_is_taken(reader: bool) -> (out: Option<AnalyticalFault>)
    ensures
        out is None,
{
    let out = analytical_fault(Analytical { reader, memory_bytes: None, slices: None, endpoints: false });
    proof {
        if let Some(why) = out {
            assert(faulty(why, Analytical { reader, memory_bytes: None, slices: None, endpoints: false }));
        }
    }
    out
}

}
