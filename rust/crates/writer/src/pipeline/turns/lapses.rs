//! How a redemption records the turns that ended before it records its own grant.
//!
//! The next writer may read an earlier clock and hold an unrecorded end for a live turn. So no grant is made while one end
//! would stay unrecorded.
//!
//! `verification/verus/lapsed_before_grant` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::{div_mod::{lemma_fundamental_div_mod, lemma_mod_bound, lemma_mod_multiples_basic}, mul::{lemma_mul_inequality, lemma_mul_is_commutative}}, prelude::*};

#[cfg_attr(verus_keep_ghost, verus_verify)]
/// How many whole groups of ends one redemption appends. Each group is one round to the keepers, and no other write is
/// ordered meanwhile.
pub(super) const LAPSE_GROUPS: usize = 4;

/// The groups that one redemption appends for the ends of `lapsed` turns.
pub(super) struct Ends {
    /// The most records of one group.
    pub(super) group: usize,
    /// How many ends go ahead in whole groups.
    pub(super) ahead: usize,
    /// Whether the grant follows. The remaining ends then share its group, ahead of it.
    pub(super) grant: bool,
}

/// Every end goes ahead of a grant, or no grant is made and a bounded number of ends is recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.group == (if burst == 0 { 1 } else { burst }),
        out.ahead <= lapsed,
        out.ahead <= LAPSE_GROUPS * out.group,
        out.ahead as int % out.group as int == 0,
        out.grant ==> lapsed - out.ahead < out.group,
        !out.grant ==> out.ahead == LAPSE_GROUPS * out.group && lapsed - out.ahead >= out.group,
))]
pub(super) fn ends(lapsed: usize, burst: usize) -> Ends {
    let group = if burst == 0 { 1 } else { burst };
    let groups = lapsed / group;
    #[cfg(verus_keep_ghost)]
    proof! {
        let l = lapsed as int;
        let g = group as int;
        let n = groups as int;
        let most = LAPSE_GROUPS as int;
        lemma_fundamental_div_mod(l, g);
        lemma_mod_bound(l, g);
        lemma_mul_is_commutative(g, n);
        lemma_mod_multiples_basic(n, g);
        lemma_mod_multiples_basic(most, g);
        if n <= most {
            lemma_mul_inequality(n, most, g);
        } else {
            lemma_mul_inequality(most + 1, n, g);
            assert((most + 1) * g == most * g + g) by (nonlinear_arith);
        }
    }
    if groups > LAPSE_GROUPS {
        Ends { group, ahead: LAPSE_GROUPS * group, grant: false }
    } else {
        Ends { group, ahead: groups * group, grant: true }
    }
}
