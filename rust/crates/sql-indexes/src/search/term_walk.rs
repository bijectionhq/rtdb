//! What one version makes of its postings, which a search read visits term after term.
//!
//! Several slices of one version can post one term. A version that is wrongly passed over is missing from the answer, and a
//! term that adds twice moves the version in the ranking. The Verus area is `term_walk`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a posting stands to the last one of its version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Posting {
    /// The first posting of its term.
    New,
    /// Another slice of a posting that was counted.
    Repeated,
    /// Two postings of one version tell of different texts.
    Inconsistent,
}

/// How many terms a version has met after a posting of the term at `offset`, or none where it is out. `met` is the count
/// before it. Terms are met in order, so a version that misses one is out for good.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < usize::MAX,
    ensures out == (match met {
        Some(count) => Some(if count == offset { (offset + 1) as usize } else { count }),
        None => if offset == 0 { Some(1usize) } else { None },
    }),
))]
pub fn terms_met(met: Option<usize>, offset: usize) -> Option<usize> {
    match met {
        Some(count) if count == offset => Some(count + 1),
        Some(count) => Some(count),
        None if offset == 0 => Some(1),
        None => None,
    }
}

/// Whether a posting of the term at `offset` adds to the score of a version whose last posting is of the term at `last`.
/// Each posting carries the `length` of the text and the `frequency` of the term in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Inconsistent <==> length != last_length || (offset == last && frequency != last_frequency),
    out is New <==> length == last_length && offset != last,
))]
pub fn posting_of(
    last: usize, last_frequency: u32, last_length: u32, offset: usize, frequency: u32, length: u32,
) -> Posting {
    if length != last_length {
        Posting::Inconsistent
    } else if offset != last {
        Posting::New
    } else if frequency == last_frequency {
        Posting::Repeated
    } else {
        Posting::Inconsistent
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_version_meets_each_term_once_whatever_its_slices() {
        let walk = |offsets: &[usize]| offsets.iter().fold(None, |met, &offset| terms_met(met, offset));
        assert_eq!(walk(&[0, 0, 1, 1, 1, 2]), Some(3));
        assert_eq!(walk(&[0, 2, 2]), Some(1));
        assert_eq!(walk(&[1, 2]), None);
    }
}
