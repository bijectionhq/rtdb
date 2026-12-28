//! The pairs of a live join for which its ON fails, over one commit.
//!
//! A join fails where a pair of rows with equal keys fails its ON, as a fresh read does. The live join applies the changes of
//! its left side before those of its right side, so on the way it asks pairs that stand together neither before the commit
//! nor after it. Such a pair comes and goes, and its weights cancel. No pair failed before the commit, so after the last
//! change the weights say whether one fails now. The Verus area is `failed_pairs`.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::maintained::Refusal;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct FailedPairs {
    weight: i128,
    /// Why the last pair failed. Any reason refuses the view alike.
    why: Refusal,
}

#[cfg(verus_keep_ghost)]
verus! {
impl FailedPairs {
    pub closed spec fn weight(self) -> int { self.weight as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FailedPairs {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.weight() == 0))]
    pub(super) fn none() -> Self { Self { weight: 0, why: Refusal::Overflow } }

    /// Whether the pair matches. One whose ON fails matches nothing, and stands here with its weight: `peers` copies of the
    /// other row for each of the `delta` that come or go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            truth matches Ok(matches) ==> out == Ok::<bool, Refusal>(matches) && final(self).weight() == old(self).weight(),
            truth is Err && out is Ok ==> out == Ok::<bool, Refusal>(false)
                && final(self).weight() == old(self).weight() + peers * delta,
            i128::MIN <= old(self).weight() + peers * delta <= i128::MAX ==> out is Ok,
    ))]
    pub(super) fn judge(&mut self, truth: Result<bool, Refusal>, peers: i64, delta: i64) -> Result<bool, Refusal> {
        match truth {
            Ok(matches) => Ok(matches),
            Err(why) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(-0x4000_0000_0000_0000_0000_0000_0000_0000 <= peers * delta <= 0x4000_0000_0000_0000_0000_0000_0000_0000)
                        by (nonlinear_arith)
                        requires
                            -0x8000_0000_0000_0000 <= peers <= 0x7fff_ffff_ffff_ffff,
                            -0x8000_0000_0000_0000 <= delta <= 0x7fff_ffff_ffff_ffff;
                }
                let moved = peers as i128 * delta as i128;
                match self.weight.checked_add(moved) {
                    Some(weight) => {
                        self.weight = weight;
                        self.why = why;
                        Ok(false)
                    },
                    None => Err(Refusal::Overflow),
                }
            },
        }
    }

    /// Whether the commit leaves no failed pair.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == (self.weight() == 0)))]
    pub(super) fn settled(self) -> Result<(), Refusal> { if self.weight == 0 { Ok(()) } else { Err(self.why) } }
}
