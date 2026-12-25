//! Whether a replacement masks every open erase that the image of a lost source names.
//!
//! A replacement is born under the closures that its family head holds. Its own files can hold the rows of an erase that none
//! of them holds, so it answers for the erases of an image only where a closure holds each one: for an erase of the source the
//! same erase with the same units, and for an erase of another database that the source resolved the erase at that position.
//! A closure without a unit holds nothing, so an erase of whole rows is never answered for.
//!
//! Verus area `image_answer`. The caller makes the digests of the units (`units_digest`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place of an erase: its issuer and the position in the issuer's log.
#[derive(Clone, Copy)]
pub(super) struct At {
    pub(super) issuer: u128,
    pub(super) position: u64,
}

/// An open erase of the source, as its image names it.
#[derive(Clone, Copy)]
pub(super) struct Named {
    pub(super) at: At,
    pub(super) t_e: i64,
    /// By when its files are due to be rewritten.
    pub(super) due: i64,
    /// One digest over its units.
    pub(super) units: [u8; 32],
}

/// A closure that the replacement is born under.
#[derive(Clone, Copy)]
pub(super) struct Closure {
    pub(super) at: At,
    pub(super) t_e: i64,
    pub(super) due: i64,
    /// One digest over the units that it closes. `None` where it closes none.
    pub(super) units: Option<[u8; 32]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The closure holds the erase at `at`.
pub(super) open spec fn holds(closure: Closure, at: At) -> bool {
    closure.at.issuer == at.issuer && closure.at.position == at.position && closure.units is Some
}

/// The closure holds exactly this erase, with every unit it closed.
pub(super) open spec fn masks(closure: Closure, named: Named) -> bool {
    holds(closure, named.at) && closure.t_e == named.t_e && closure.due == named.due && closure.units->0@ == named.units@
}

pub(super) open spec fn held(closures: Seq<Closure>, at: At) -> bool {
    exists|i: int| 0 <= i < closures.len() && holds(#[trigger] closures[i], at)
}

pub(super) open spec fn masked(closures: Seq<Closure>, named: Named) -> bool {
    exists|i: int| 0 <= i < closures.len() && masks(#[trigger] closures[i], named)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn same_digest(one: &[u8; 32], other: &[u8; 32]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= 32, forall|j: int| 0 <= j < i ==> (#[trigger] one@[j]) == other@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if one[i] != other[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(*closure, at)))]
fn holds_at(closure: &Closure, at: At) -> bool {
    closure.at.issuer == at.issuer && closure.at.position == at.position && closure.units.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == masks(*closure, *named)))]
fn masks_whole(closure: &Closure, named: &Named) -> bool {
    if !holds_at(closure, named.at) || closure.t_e != named.t_e || closure.due != named.due { return false; }
    match &closure.units { Some(units) => same_digest(units, &named.units), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(closures@, at)))]
fn is_held(closures: &[Closure], at: At) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= closures@.len(), forall|i: int| 0 <= i < next ==> !holds(#[trigger] closures@[i], at),
        decreases closures@.len() - next,
    ))]
    while next < closures.len() {
        if holds_at(&closures[next], at) { return true; }
        next += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == masked(closures@, *named)))]
fn is_masked(closures: &[Closure], named: &Named) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= closures@.len(), forall|i: int| 0 <= i < next ==> !masks(#[trigger] closures@[i], *named),
        decreases closures@.len() - next,
    ))]
    while next < closures.len() {
        if masks_whole(&closures[next], named) { return true; }
        next += 1;
    }
    false
}

/// An erase that the image names and that no closure holds: of another database among `resolved` first, then of the source's
/// `own`. `None` where the replacement answers for all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> {
            &&& forall|i: int| 0 <= i < resolved@.len() ==> held(closures@, #[trigger] resolved@[i])
            &&& forall|i: int| 0 <= i < own@.len() ==> masked(closures@, #[trigger] own@[i])
        },
        out matches Some(at) ==> {
            ||| exists|i: int| 0 <= i < resolved@.len() && #[trigger] resolved@[i] == at && !held(closures@, at)
            ||| exists|i: int| 0 <= i < own@.len() && (#[trigger] own@[i]).at == at && !masked(closures@, own@[i])
        },
))]
pub(super) fn first_unmasked(resolved: &[At], own: &[Named], closures: &[Closure]) -> Option<At> {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= resolved@.len(), forall|i: int| 0 <= i < next ==> held(closures@, #[trigger] resolved@[i]),
        decreases resolved@.len() - next,
    ))]
    while next < resolved.len() {
        if !is_held(closures, resolved[next]) { return Some(resolved[next]); }
        next += 1;
    }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= own@.len(),
            forall|i: int| 0 <= i < resolved@.len() ==> held(closures@, #[trigger] resolved@[i]),
            forall|i: int| 0 <= i < next ==> masked(closures@, #[trigger] own@[i]),
        decreases own@.len() - next,
    ))]
    while next < own.len() {
        if !is_masked(closures, &own[next]) { return Some(own[next].at); }
        next += 1;
    }
    None
}
