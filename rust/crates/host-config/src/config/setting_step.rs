//! What a stated number of the configuration means, and which settings contradict each other.
//!
//! A setting is taken as it is written or refused. None is turned into another number, and none is dropped because a second
//! one decides. The Verus area `stated_settings` proves this over the shipped functions. The text of a setting is read
//! before, and a ratio is a floating-point number, which the prover does not read.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SizeFault {
    /// The size is stated in bytes and as a ratio, and only one could be used.
    Twice,
    NotPositive,
}

/// Only a null engine document takes the empty mapping default.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_null { None } else { Some(document) },
))]
pub(super) fn engine_document<T>(is_null: bool, document: T) -> Option<T> {
    if is_null { None } else { Some(document) }
}

/// Only omission disables authentication. Preserve both policies and decoder refusals.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match configured { Some(result) => result, None => Ok(disabled) },
))]
pub(super) fn authentication_step<T, E>(configured: Option<Result<T, E>>, disabled: T) -> Result<T, E> {
    match configured {
        Some(result) => result,
        None => Ok(disabled),
    }
}

/// The size of a cache in bytes, or `None` where a ratio decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(size)) ==> (bytes is Some) && size as int == (bytes->0) as int && size > 0 && !ratio_stated,
        out matches Ok(None) ==> (bytes is None),
        out matches Err(SizeFault::Twice) ==> (bytes is Some) && ratio_stated,
        out matches Err(SizeFault::NotPositive) ==> (bytes is Some) && bytes->0 <= 0,
))]
pub(super) const fn cache_size(bytes: Option<i64>, ratio_stated: bool) -> Result<Option<u64>, SizeFault> {
    match bytes {
        None => Ok(None),
        Some(bytes) => {
            if ratio_stated {
                Err(SizeFault::Twice)
            } else if bytes <= 0 {
                Err(SizeFault::NotPositive)
            } else {
                Ok(Some(bytes as u64))
            }
        }
    }
}

/// A count of threads. Zero switches the work off, and a negative count is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (count >= 0),
        (out is Some) ==> (out->0) as int == count as int,
))]
pub(super) const fn threads(count: i32) -> Option<usize> {
    if count < 0 { None } else { Some(count as usize) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ShareFault {
    NoCache,
    NoExecution,
}

/// The memory left for execution beside a cache of `cache` bytes. The two fill the limit exactly, and neither is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(execution) ==> cache > 0 && execution > 0 && cache + execution == limit,
        out matches Err(ShareFault::NoCache) ==> cache == 0,
        out matches Err(ShareFault::NoExecution) ==> cache >= limit,
))]
pub(super) const fn execution_share(limit: usize, cache: usize) -> Result<usize, ShareFault> {
    if cache == 0 {
        Err(ShareFault::NoCache)
    } else if cache >= limit {
        Err(ShareFault::NoExecution)
    } else {
        Ok(limit - cache)
    }
}

/// What `limit` lacks of `needed`, if it lacks anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (limit >= needed),
        (out is Some) ==> out->0 > 0 && limit + out->0 == needed,
))]
pub(super) const fn missing_bytes(needed: usize, limit: usize) -> Option<usize> {
    if limit >= needed { None } else { Some(needed - limit) }
}

/// What the section `analytical` says beside its mode.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Analytical {
    pub(super) reader: bool,
    pub(super) memory_bytes: Option<u64>,
    pub(super) slices: Option<u32>,
    /// It lists endpoints of readers.
    pub(super) endpoints: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AnalyticalFault {
    NoMemory,
    NoSlices,
    /// Only a reader has the memory region that the setting sizes.
    MemoryOfNoReader,
    /// Only a node that plans queries deals slices to readers.
    ReaderDealsSlices,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AnalyticalFault {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == match self {
            AnalyticalFault::NoMemory => "analytical.analyticalMemoryBytes must be positive"@,
            AnalyticalFault::NoSlices => "analytical.parallelSlices must be positive"@,
            AnalyticalFault::MemoryOfNoReader => "analytical.analyticalMemoryBytes requires analytical.mode 'stateless_reader'"@,
            AnalyticalFault::ReaderDealsSlices => "analytical.parallelSlices and analytical.analyticalEndpoints require analytical.mode 'read_write'"@,
        },
    ))]
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::NoMemory => "analytical.analyticalMemoryBytes must be positive",
            Self::NoSlices => "analytical.parallelSlices must be positive",
            Self::MemoryOfNoReader => "analytical.analyticalMemoryBytes requires analytical.mode 'stateless_reader'",
            Self::ReaderDealsSlices => "analytical.parallelSlices and analytical.analyticalEndpoints require analytical.mode 'read_write'",
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn faulty(why: AnalyticalFault, stated: Analytical) -> bool {
    match why {
        AnalyticalFault::NoMemory => stated.memory_bytes == Some(0u64),
        AnalyticalFault::NoSlices => stated.slices == Some(0u32),
        AnalyticalFault::MemoryOfNoReader => (stated.memory_bytes is Some) && !stated.reader,
        AnalyticalFault::ReaderDealsSlices => stated.reader && ((stated.slices is Some) || stated.endpoints),
    }
}

}

/// Why the settings of the section contradict each other, if they do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(why) ==> faulty(why, stated),
        out is None ==> forall|why: AnalyticalFault| !#[trigger] faulty(why, stated),
))]
pub(super) const fn analytical_fault(stated: Analytical) -> Option<AnalyticalFault> {
    if let Some(bytes) = stated.memory_bytes {
        if bytes == 0 {
            return Some(AnalyticalFault::NoMemory);
        }
        if !stated.reader {
            return Some(AnalyticalFault::MemoryOfNoReader);
        }
    }
    if let Some(slices) = stated.slices {
        if slices == 0 {
            return Some(AnalyticalFault::NoSlices);
        }
        if stated.reader {
            return Some(AnalyticalFault::ReaderDealsSlices);
        }
    }
    if stated.reader && stated.endpoints {
        return Some(AnalyticalFault::ReaderDealsSlices);
    }
    None
}
