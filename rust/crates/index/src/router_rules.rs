//! When a staged index and a learned router may be asked, and how much of a router a page has to open.
//!
//! A stage ends at its deadline. A router serves only after an owner proved that it covers every row of its place, and never
//! again once an erase took a row that trained it. A page that asks for a part of the nearest rows opens the cells in which
//! each measured probe found that part. The Verus area is `router_rules`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::{
    arithmetic::{div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_strictly_increases, pow2}},
    bits::lemma_u128_shr_is_div, prelude::*,
};

/// One phase of a committed place router's lifetime.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RouterGenerationState {
    Staged,
    Active { activated_at: Version },
    Tainted { tainted_at: Version },
    Retired { retired_at: Version },
}

/// Why a router is not activated.
pub enum NotActivated {
    /// It is not staged, or was staged at or after the decision.
    NoStage,
    /// Some owner did not answer, or misses a section.
    Uncovered,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A stage may be used before its deadline and not at it.
pub open spec fn stage_lives(now: int, deadline: int) -> bool { now < deadline }

/// Where a router entered the phase it is in.
pub open spec fn entered(state: RouterGenerationState, staged_at: Version) -> u64 {
    match state {
        RouterGenerationState::Staged => staged_at.0,
        RouterGenerationState::Active { activated_at } => activated_at.0,
        RouterGenerationState::Tainted { tainted_at } => tainted_at.0,
        RouterGenerationState::Retired { retired_at } => retired_at.0,
    }
}

/// A committed row of a router names a phase that it can have reached.
pub open spec fn committed(state: RouterGenerationState, staged_at: Version) -> bool {
    state is Staged || staged_at.0 < entered(state, staged_at)
}

/// The number that the bits of a binary64 below one stand for, times 2^1074, is this times the power of its exponent.
pub open spec fn significand(bits: u64) -> int { 0x10_0000_0000_0000 + bits as int % 0x10_0000_0000_0000 }

/// How far the significand stands behind the point.
pub open spec fn behind(bits: u64) -> int { 1075 - bits as int / 0x10_0000_0000_0000 }

/// How many neighbours a probe finds in the first `cells` cells, where each number names the cell of one neighbour.
#[verifier::opaque]
pub open spec fn found(trial: Seq<u16>, cells: int) -> int
    decreases trial.len(),
{
    if trial.len() == 0 { 0 } else { found(trial.drop_last(), cells) + if trial.last() <= cells { 1int } else { 0 } }
}

/// Whether opening this many cells attains the requested fraction of the nearest neighbours.
pub open spec fn meets_recall(nearest: Seq<u16>, bits: u64, cells: int) -> bool {
    let held = found(nearest, cells);
    if nearest.len() == 0 || bits == 0x3ff0_0000_0000_0000 {
        held >= nearest.len()
    } else {
        held * pow2(behind(bits) as nat) >= significand(bits) * nearest.len()
    }
}

proof fn more_cells_find_more(trial: Seq<u16>, few: int, many: int)
    requires few <= many,
    ensures 0 <= found(trial, few) <= found(trial, many) <= trial.len(),
    decreases trial.len(),
{
    reveal(found);
    if trial.len() > 0 { more_cells_find_more(trial.drop_last(), few, many); }
}

proof fn all_cells_find_all(trial: Seq<u16>)
    ensures found(trial, u16::MAX as int) == trial.len(),
    decreases trial.len(),
{
    reveal(found);
    if trial.len() > 0 { all_cells_find_all(trial.drop_last()); }
}

}

/// Whether an instant lies before a deadline that is not part of the time that it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stage_lives(now as int, deadline as int),
))]
pub fn before_deadline(now: i64, deadline: i64) -> bool { now < deadline }

/// Activates a staged router at `at`, once its owners have proved coverage there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(next) => state is Staged && covered && staged_at.0 < at.0 && next is Active && entered(next, staged_at) == at.0,
        Err(NotActivated::NoStage) => !(state is Staged) || at.0 <= staged_at.0,
        Err(NotActivated::Uncovered) => !covered,
    },
))]
pub fn activated(
    state: RouterGenerationState, staged_at: Version, at: Version, covered: bool,
) -> Result<RouterGenerationState, NotActivated> {
    let staged = matches!(state, RouterGenerationState::Staged);
    if !staged || at.0 <= staged_at.0 { return Err(NotActivated::NoStage); }
    if !covered { return Err(NotActivated::Uncovered); }
    Ok(RouterGenerationState::Active { activated_at: at })
}

/// Ends a router at `at`, because an erase takes something that trained it. One that was ended before stays as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> {
            &&& !(state is Retired)
            &&& next is Tainted
            &&& entered(state, staged_at) <= entered(next, staged_at) <= at.0
            &&& if state is Tainted { next == state } else { entered(state, staged_at) < at.0 && entered(next, staged_at) == at.0 }
        },
        out is None ==> state is Retired || at.0 <= entered(state, staged_at),
))]
pub fn tainted(state: RouterGenerationState, staged_at: Version, at: Version) -> Option<RouterGenerationState> {
    let last = match state {
        RouterGenerationState::Staged => staged_at.0,
        RouterGenerationState::Active { activated_at } => activated_at.0,
        RouterGenerationState::Tainted { tainted_at } => return if tainted_at.0 <= at.0 { Some(state) } else { None },
        RouterGenerationState::Retired { .. } => return None,
    };
    if at.0 <= last { None } else { Some(RouterGenerationState::Tainted { tainted_at: at }) }
}

/// Retires a tainted router at `at`, after its owner removed what it learned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> state is Tainted && entered(state, at) < at.0 && next is Retired && entered(next, at) == at.0,
        out is None ==> !(state is Tainted) || at.0 <= entered(state, at),
))]
pub fn retired(state: RouterGenerationState, at: Version) -> Option<RouterGenerationState> {
    match state {
        RouterGenerationState::Tainted { tainted_at } =>
            if tainted_at.0 < at.0 { Some(RouterGenerationState::Retired { retired_at: at }) } else { None },
        _ => None,
    }
}

/// Whether a committed row names a phase after its stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == committed(state, staged_at)))]
pub fn in_order(state: RouterGenerationState, staged_at: Version) -> bool {
    match state {
        RouterGenerationState::Staged => true,
        RouterGenerationState::Active { activated_at } => staged_at.0 < activated_at.0,
        RouterGenerationState::Tainted { tainted_at } => staged_at.0 < tainted_at.0,
        RouterGenerationState::Retired { retired_at } => staged_at.0 < retired_at.0,
    }
}

/// From which version on a router serves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some == state is Active, out matches Some(at) ==> at.0 == entered(state, at),
))]
pub fn activation(state: RouterGenerationState) -> Option<Version> {
    match state {
        RouterGenerationState::Active { activated_at } => Some(activated_at),
        _ => None,
    }
}

/// A fractional target asks for the exact ceiling. Every other target asks for all neighbours.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= limit,
        (limit == 0 || bits == 0 || bits >= 0x3ff0_0000_0000_0000) ==> out == limit,
        limit > 0 && 0 < bits < 0x3ff0_0000_0000_0000 ==> (
            out >= 1 && (out - 1) * pow2(behind(bits) as nat) < significand(bits) * limit <= out * pow2(behind(bits) as nat)
        ),
))]
pub fn target_hits(limit: usize, bits: u64) -> usize {
    if limit == 0 || bits == 0 || bits >= 0x3ff0_0000_0000_0000 { return limit; }
    hits(limit, bits)
}

/// The least number of `limit` neighbours that is at least the part named by the bits of a binary64 between zero and one. The
/// exact product decides: a rounded one can hide a remainder, for example 10 times binary64 0.1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0, bits < 0x3ff0_0000_0000_0000,
    ensures
        1 <= out <= limit,
        (out - 1) * pow2(behind(bits) as nat) < significand(bits) * limit <= out * pow2(behind(bits) as nat),
))]
pub fn hits(limit: usize, bits: u64) -> usize {
    // A binary64 keeps 52 bits of its significand below its exponent.
    let shift = 1075 - bits / 0x10_0000_0000_0000;
    let significand = 0x10_0000_0000_0000 + bits % 0x10_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma2_to64();
        lemma2_to64_rest();
        assert(significand as int * limit as int <= 0x20_0000_0000_0000 * 0x1_0000_0000_0000_0000) by (nonlinear_arith)
            requires significand <= 0x20_0000_0000_0000, limit <= 0x1_0000_0000_0000_0000;
        assert(significand as int * limit as int >= 1) by (nonlinear_arith) requires significand >= 1, limit >= 1;
    }
    // A denominator past the product needs exactly one hit.
    if shift >= 128 {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_pow2_adds(64, 64);
            if shift > 128 { lemma_pow2_strictly_increases(128, shift as nat); }
        }
        return 1;
    }
    let numerator = significand as u128 * limit as u128;
    let whole = (numerator - 1) >> (shift as u128);
    #[cfg(verus_keep_ghost)]
    proof! {
        let unit = pow2(shift as nat) as int;
        lemma_u128_shr_is_div((numerator - 1) as u128, shift as u128);
        lemma_pow2_pos(shift as nat);
        // The least exponent below one is 53 places behind the point, so the product fits a usize again.
        if shift > 53 { lemma_pow2_strictly_increases(53, shift as nat); }
        lemma_fundamental_div_mod(numerator - 1, unit);
        lemma_mod_pos_bound(numerator - 1, unit);
        assert(whole * unit <= numerator - 1 < (whole + 1) * unit) by (nonlinear_arith)
            requires numerator - 1 == unit * whole + (numerator - 1) % unit, 0 <= (numerator - 1) % unit < unit;
        assert(whole < limit) by (nonlinear_arith)
            requires whole * unit <= numerator - 1, numerator == significand * limit, significand <= unit, unit >= 1, limit >= 1;
    }
    1 + whole as usize
}

/// How many neighbours of a trial lie in the first `cells` cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == found(trial@, cells as int), out <= trial@.len()))]
fn found_in(trial: &[u16], cells: u16) -> usize {
    let mut count = 0;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(found(trial@.subrange(0, 0), cells as int) == 0) by { reveal(found); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= trial@.len(), count <= at, count == found(trial@.subrange(0, at as int), cells as int),
        decreases trial@.len() - at,
    ))]
    while at < trial.len() {
        if trial[at] <= cells { count += 1; }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(found);
            assert(trial@.subrange(0, at as int).drop_last() =~= trial@.subrange(0, at - 1));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(trial@.subrange(0, at as int) =~= trial@); }
    count
}

/// The fewest cells in which a trial finds `wanted` of its neighbours.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires wanted <= trial@.len(),
    ensures
        found(trial@, out as int) >= wanted,
        forall|fewer: int| 0 <= fewer < out ==> #[trigger] found(trial@, fewer) < wanted,
))]
pub fn cells_with(trial: &[u16], wanted: usize) -> u16 {
    let mut low: u16 = 0;
    let mut high: u16 = u16::MAX;
    #[cfg(verus_keep_ghost)]
    proof! { all_cells_find_all(trial@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high, found(trial@, high as int) >= wanted,
            forall|fewer: int| 0 <= fewer < low ==> #[trigger] found(trial@, fewer) < wanted,
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if found_in(trial, middle) >= wanted {
            high = middle;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|fewer: int| 0 <= fewer <= middle implies #[trigger] found(trial@, fewer) < wanted by {
                    more_cells_find_more(trial@, fewer, middle as int);
                }
            }
            low = middle + 1;
        }
    }
    low
}

/// The threshold for one trial, including full recall and a trial with no neighbours.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < bits <= 0x3ff0_0000_0000_0000,
    ensures forall|cells: int| 0 <= cells ==>
        (#[trigger] meets_recall(nearest@, bits, cells) <==> out <= cells),
))]
pub(crate) fn trial_cells(nearest: &[u16], bits: u64) -> usize {
    let wanted = target_hits(nearest.len(), bits);
    let out = cells_with(nearest, wanted);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|cells: int| 0 <= cells implies
            (#[trigger] meets_recall(nearest@, bits, cells) <==> out <= cells) by {
            let held = found(nearest@, cells);
            if out <= cells {
                more_cells_find_more(nearest@, out as int, cells);
            }
            assert((held >= wanted) == (out <= cells));
            if nearest@.len() > 0 && bits < 0x3ff0_0000_0000_0000 {
                lemma_pow2_pos(behind(bits) as nat);
                let unit = pow2(behind(bits) as nat) as int;
                if held >= wanted {
                    assert(held * unit >= wanted * unit) by (nonlinear_arith)
                        requires held >= wanted, unit > 0;
                } else {
                    assert(held * unit <= (wanted - 1) * unit) by (nonlinear_arith)
                        requires held <= wanted - 1, unit > 0;
                }
            }
        }
    }
    out as usize
}
