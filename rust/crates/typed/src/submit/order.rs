//! Stable physical positions of a typed decision. A local arm has no span.
//! The input already contains its deadline edits, after all user mutations.
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop guard bounds the slot.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Lane { Home, Span, Terminal }

/// One submitted arm has either its original order or a physical-to-submitted map.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArmSlots<'a> {
    Identity(usize),
    Staged(&'a [u32]),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if (ordinal as int) < count { Some(ordinal) } else { None }),
))]
fn bounded_slot(ordinal: u32, count: usize) -> Option<u32> {
    if (ordinal as usize) < count { Some(ordinal) } else { None }
}

/// Both ends of a staged mapping must name slots in the same arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match arm {
        ArmSlots::Identity(size) => if (physical as int) < size { Some(physical) } else { None },
        ArmSlots::Staged(slots) =>
            if physical < slots@.len() && slots@[physical as int] < slots@.len() {
                Some(slots@[physical as int])
            } else {
                None
            },
    },
))]
pub(super) fn submitted_slot(arm: ArmSlots<'_>, physical: u32) -> Option<u32> {
    match arm {
        ArmSlots::Identity(size) => bounded_slot(physical, size),
        ArmSlots::Staged(slots) => {
            let index = physical as usize;
            if index >= slots.len() { return None; }
            bounded_slot(slots[index], slots.len())
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_erase && (alternative || guarded || has_deadline || has_ordinary)),
))]
pub fn mixed_erase(has_erase: bool, alternative: bool, guarded: bool, has_deadline: bool, has_ordinary: bool) -> bool {
    has_erase && (alternative || guarded || has_deadline || has_ordinary)
}

/// Slot of a terminal erase after ordinary mutations and deadline edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ordinary as int + deadlines as int + rank as int,
))]
pub fn terminal_slot(ordinary: usize, deadlines: usize, rank: usize) -> u128 {
    ordinary as u128 + deadlines as u128 + rank as u128
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Placement {
    Home,
    Schema { after_placed_write: bool },
    Row { placed: bool },
    Erase,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match op {
        Placement::Schema { after_placed_write: true } => None,
        Placement::Row { placed: true } => Some(Lane::Span),
        Placement::Erase => Some(Lane::Terminal),
        _ => Some(Lane::Home),
    },
))]
pub fn route(op: Placement) -> Option<Lane> {
    match op {
        Placement::Schema { after_placed_write: true } => None,
        Placement::Row { placed: true } => Some(Lane::Span),
        Placement::Erase => Some(Lane::Terminal),
        Placement::Home | Placement::Schema { after_placed_write: false } | Placement::Row { placed: false } => Some(Lane::Home),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
/// An exact, strictly increasing enumeration of the requested lane. Equal
/// operation values in different slots cannot be exchanged or collapsed.
pub open spec fn selects(lanes: Seq<Lane>, lane: Lane, slots: Seq<usize>, end: int) -> bool {
    &&& 0 <= end <= lanes.len()
    &&& slots.len() <= end
    &&& forall|j: int| 0 <= j < slots.len() ==>
        #[trigger] slots[j] < end && lanes[slots[j] as int] == lane
    &&& forall|i: int, j: int| 0 <= i < j < slots.len() ==>
        #[trigger] slots[i] < #[trigger] slots[j]
    &&& forall|i: int| 0 <= i < end && #[trigger] lanes[i] == lane ==> slots.contains(i as usize)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    selects(lanes@, lane, out@, lanes@.len() as int),
))]
pub fn select(lanes: &[Lane], lane: Lane) -> Vec<usize> {
    let mut result = Vec::new();
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant selects(lanes@, lane, result@, index as int),
        decreases lanes.len() - index,
    ))]
    while index < lanes.len() {
        let selected = match lanes[index] {
            Lane::Home => matches!(lane, Lane::Home),
            Lane::Span => matches!(lane, Lane::Span),
            Lane::Terminal => matches!(lane, Lane::Terminal),
        };
        if selected {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = result@; }
            result.push(index);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i <= index && #[trigger] lanes@[i] == lane implies
                    result@.contains(i as usize) by {
                    if i < index {
                        let j = choose|j: int| 0 <= j < before.len() && before[j] == i;
                        assert(result@[j] == i);
                    } else { assert(result@[before.len() as int] == i); }
                }
            }
        }
        index += 1;
    }
    result
}
