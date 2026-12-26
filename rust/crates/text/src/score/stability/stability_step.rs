//! Which box a rank certificate starts from, and the counts and weights that bound it.
//!
//! `verification/verus/w25_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far the corpus may move before the rank is checked again.
pub(crate) enum Boxing {
    /// There is no order to hold, so every corpus is inside.
    Unbounded,
    /// The widest box around the center that proves the order.
    Narrowed,
    /// Only the center itself.
    Exact,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn boxed(candidates: int, centers: bool) -> Boxing {
    if candidates == 0 { Boxing::Unbounded } else if centers { Boxing::Narrowed } else { Boxing::Exact }
}

pub open spec fn weight<W>(counted: Option<W>, least: W) -> W {
    match counted { Some(weight) => weight, None => least }
}

}

/// Which box a certificate starts from. `centers` says that a box can be laid around the counts of the center.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == boxed(candidates as int, centers)))]
pub(crate) fn boxing(candidates: usize, centers: bool) -> Boxing {
    if candidates == 0 {
        Boxing::Unbounded
    } else if centers {
        Boxing::Narrowed
    } else {
        Boxing::Exact
    }
}

/// The least and the greatest count that a corpus can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == 0, out.1 == i128::MAX, forall|count: i128| count >= 0 ==> out.0 <= count <= out.1,
))]
pub(crate) fn every_count() -> (i128, i128) { (0, i128::MAX) }

/// A total with one more signed part. A sum outside the range stops the build that runs it, and never wraps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i128::MIN <= total + part <= i128::MAX,
    ensures out == total + part,
))]
pub(crate) fn raised(total: i128, part: i128) -> i128 { total + part }

/// The lower weight of a term. A term that some corpus of the box does not hold counts for the least.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == weight(counted, least)))]
pub(crate) fn lower_weight<W>(counted: Option<W>, least: W) -> W {
    match counted {
        Some(weight) => weight,
        None => least,
    }
}
