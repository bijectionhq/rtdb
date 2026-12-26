//! Which overload a row takes where an argument of the call has several types. Verus area `overload_choice`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an overload that the plan names fits the types of a row's arguments.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fit {
    /// It was planned for these types.
    Planned,
    /// It was planned for others and takes these too. The number is its place among the overloads of the function.
    Takes(u16),
    Refuses,
}

/// The place in `fits` of the overload that the row takes: a planned one, and otherwise the first of the function that takes
/// the types.
/// Equal ranks and repeated planned matches retain the earliest row leg.
/// `None` where each refuses them, and the row is refused: another type's overload is never taken for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(at) => at < fits@.len() && match fits@[at as int] {
                Fit::Planned => forall|prior: int| 0 <= prior < at ==> !(#[trigger] fits@[prior] is Planned),
                Fit::Takes(place) => forall|other: int| 0 <= other < fits@.len() ==> match #[trigger] fits@[other] {
                    Fit::Planned => false,
                    Fit::Takes(later) => place <= later && (place == later ==> at <= other),
                    Fit::Refuses => true,
                },
                Fit::Refuses => false,
            },
            None => forall|other: int| 0 <= other < fits@.len() ==> #[trigger] fits@[other] is Refuses,
        },
))]
#[allow(clippy::indexing_slicing, reason = "The index stands below the length that was read.")]
pub fn choose(fits: &[Fit]) -> Option<usize> {
    let mut best: Option<(usize, u16)> = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= fits@.len(),
            match best {
                Some((held, place)) => held < at && fits@[held as int] == Fit::Takes(place)
                    && forall|other: int| 0 <= other < at ==> match #[trigger] fits@[other] {
                        Fit::Planned => false,
                        Fit::Takes(later) => place <= later && (place == later ==> held <= other),
                        Fit::Refuses => true,
                    },
                None => forall|other: int| 0 <= other < at ==> #[trigger] fits@[other] is Refuses,
            },
        decreases fits@.len() - at,
    ))]
    while at < fits.len() {
        match fits[at] {
            Fit::Planned => return Some(at),
            Fit::Takes(place) => {
                let sooner = match best {
                    Some((_, held)) => place < held,
                    None => true,
                };
                if sooner { best = Some((at, place)); }
            }
            Fit::Refuses => {}
        }
        at += 1;
    }
    match best {
        Some((held, _)) => Some(held),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Fit::{Planned, Refuses, Takes}, choose};

    /// (Unrun.)
    #[test]
    fn choice_prefers_the_first_best_match_and_refuses_unmatched_rows() {
        assert_eq!(choose(&[Takes(0), Planned, Planned]), Some(1));
        assert_eq!(choose(&[Takes(3), Takes(1), Refuses, Takes(1)]), Some(1));
        assert_eq!(choose(&[]), None);
        assert_eq!(choose(&[Refuses, Refuses]), None);
        assert_eq!(choose(&[Refuses, Takes(4), Takes(1), Refuses]), Some(2));
        assert_eq!(choose(&[Takes(0), Refuses, Planned]), Some(2));
    }
}
