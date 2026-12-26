//! Borrow each staged section in order. Only the two mutation arms
//! can move across cells. Shared guards always form the Home prefix.
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop and split widths bound each index.")]

use std::num::TryFromIntError;
use rtdb_typed::submit::{Condition, Guard, Mutation};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

#[path = "contribution_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contribution_step;
use contribution_step as step;

pub(super) type Edit<'a> = &'a Mutation;

pub(super) type Indexed<T> = (usize, T);

pub struct Ordinals {
    pub primary: Vec<u32>,
    pub alternative: Vec<u32>,
}

pub(super) enum Contribution<'a> {
    Guards { first: usize, items: &'a [Guard] },
    Primary(&'a [Indexed<Edit<'a>>]),
    ConditionGuards(&'a [Guard]),
    NamedCondition(Option<&'a Condition>),
    Fallback(&'a [Indexed<Edit<'a>>]),
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {
/// The section and exact payload of an original slot. Shared slots
/// carry their absolute ordinal even when two guards compare equal.
pub(super) enum Slot<'a> {
    Shared(int, &'a Guard),
    Primary(Indexed<Edit<'a>>),
    Condition(&'a Guard),
    Named(&'a Condition),
    Fallback(Indexed<Edit<'a>>),
}

impl<'a> Contribution<'a> {
    pub(super) open spec fn width_spec(&self) -> nat {
        match self {
            Self::Guards { items, .. } => items@.len(),
            Self::Primary(edits) | Self::Fallback(edits) => edits@.len(),
            Self::ConditionGuards(guards) => guards@.len(),
            Self::NamedCondition(condition) => if condition.is_some() { 1 } else { 0 },
        }
    }

    pub(super) open spec fn valid(&self) -> bool {
        match self {
            Self::Guards { first, items } => *first + items@.len() <= usize::MAX,
            _ => true,
        }
    }

    pub(super) open spec fn slot(&self, i: int) -> Slot<'a>
        recommends 0 <= i < self.width_spec(),
    {
        match self {
            Self::Guards { first, items } => Slot::Shared(*first + i, &items@[i]),
            Self::Primary(edits) => Slot::Primary(edits@[i]),
            Self::ConditionGuards(guards) => Slot::Condition(&guards@[i]),
            Self::NamedCondition(condition) => Slot::Named(condition.unwrap()),
            Self::Fallback(edits) => Slot::Fallback(edits@[i]),
        }
    }

    pub(super) open spec fn follows(&self, source: Self, start: int) -> bool {
        &&& self.valid()
        &&& 0 <= start
        &&& start + self.width_spec() <= source.width_spec()
        &&& forall|i: int| 0 <= i < self.width_spec() ==>
            #[trigger] self.slot(i) == source.slot(start + i)
    }
}

/// Precisely the prefix before the first unrepresentable source index
/// is appended. The integer equality excludes truncation.
pub(super) open spec fn appended(
    before: Seq<u32>, after: Seq<u32>, items: Seq<Indexed<Edit>>, ok: bool,
) -> bool {
    let count = after.len() - before.len();
    &&& 0 <= count <= items.len()
    &&& after.take(before.len() as int) == before
    &&& forall|i: int| 0 <= i < count ==> #[trigger] after[before.len() + i] == items[i].0
    &&& ok == (count == items.len())
    &&& !ok ==> items[count].0 > u32::MAX
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    appended(old(destination)@, final(destination)@, items@, out.is_ok()),
))]
fn append(destination: &mut Vec<u32>, items: &[Indexed<Edit<'_>>]) -> Result<(), TryFromIntError> {
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    proof! { assert(destination@.take(destination@.len() as int) =~= destination@); }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        invariant
            i <= items.len(),
            destination@.len() == old(destination)@.len() + i,
            destination@.take(old(destination)@.len() as int) == old(destination)@,
            forall|k: int| 0 <= k < i ==> #[trigger] destination@[old(destination)@.len() + k] == items@[k].0,
        decreases items.len() - i,
    ))]
    while i < items.len() {
        destination.push(u32::try_from(items[i].0)?);
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! { assert(destination@.take(old(destination)@.len() as int) =~= old(destination)@); }
        i += 1;
    }
    Ok(())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    out.valid(),
    out.width_spec() == guards@.len(),
    forall|i: int| 0 <= i < guards@.len() ==>
        #[trigger] out.slot(i) == Slot::Shared(i, &guards@[i]),
))]
pub(super) fn shared_guards(guards: &[Guard]) -> Contribution<'_> {
    // The proof takes from this call that every ordinal is a `usize`.
    let _ = guards.len();
    Contribution::Guards { first: 0, items: guards }
}

impl<'a> Contribution<'a> {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == self.width_spec()))]
    pub(super) fn width(&self) -> usize {
        match self {
            Self::Guards { items, .. } => items.len(),
            Self::Primary(edits) | Self::Fallback(edits) => edits.len(),
            Self::ConditionGuards(guards) => guards.len(),
            Self::NamedCondition(condition) => step::occupancy(condition.is_some()),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        requires self.valid(),
        ensures
            out.is_none() == (self.width_spec() < 2),
            out matches Some((left, right)) ==> {
                &&& left.width_spec() == self.width_spec() / 2
                &&& left.width_spec() + right.width_spec() == self.width_spec()
                &&& 0 < left.width_spec() < self.width_spec()
                &&& 0 < right.width_spec() < self.width_spec()
                &&& left.follows(*self, 0)
                &&& right.follows(*self, left.width_spec() as int)
            },
    ))]
    pub(super) fn split(&self) -> Option<(Self, Self)> {
        let width = self.width();
        if width < 2 {
            return None;
        }
        Some(match self {
            Self::Guards { first, items } => {
                let (left, right) = step::halves(*items);
                (Self::Guards { first: *first, items: left }, Self::Guards { first: step::behind(*first, left.len()), items: right })
            },
            Self::Primary(items) => {
                let (left, right) = step::halves(*items);
                (Self::Primary(left), Self::Primary(right))
            },
            Self::NamedCondition(_) => return None,
            Self::ConditionGuards(items) => {
                let (left, right) = step::halves(*items);
                (Self::ConditionGuards(left), Self::ConditionGuards(right))
            },
            Self::Fallback(items) => {
                let (left, right) = step::halves(*items);
                (Self::Fallback(left), Self::Fallback(right))
            },
        })
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        requires self.valid(),
        ensures ({
            let p = old(ordinals).primary@;
            let a = old(ordinals).alternative@;
            let p2 = final(ordinals).primary@;
            let a2 = final(ordinals).alternative@;
            match self {
                Self::Guards { first, items } => p2 == p && a2 == a &&
                    out.is_ok() == (items@.len() == 0 || *first + items@.len() - 1 <= u32::MAX),
                Self::Primary(edits) => a2 == a && appended(p, p2, edits@, out.is_ok()),
                Self::Fallback(edits) => p2 == p && appended(a, a2, edits@, out.is_ok()),
                _ => p2 == p && a2 == a && out.is_ok(),
            }
        }),
    ))]
    pub(super) fn ordinals(&self, ordinals: &mut Ordinals) -> Result<(), TryFromIntError> {
        match self {
            // Conversion still takes place only after this part fits.
            // Contiguity makes the last index the only one to check.
            Self::Guards { first, items } => {
                if let Some(last) = step::last_ordinal(*first, items.len()) {
                    u32::try_from(last)?;
                }
                Ok(())
            },
            Self::ConditionGuards(_) | Self::NamedCondition(_) => Ok(()),
            Self::Primary(edits) => append(&mut ordinals.primary, edits),
            Self::Fallback(edits) => append(&mut ordinals.alternative, edits),
        }
    }
}
