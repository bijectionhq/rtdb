//! Where the slots of one transaction block end: the first version whose edit displaced each sample.
//!
//! The base mask holds displacements that the floor absorbed, and its slots stay sealed. A later mask that repeats a slot
//! changes nothing at any cut, so the first one counts. The Verus area `slot_end` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum SlotEnd {
    Sealed,
    Live,
    At(Version),
}

#[cfg(verus_keep_ghost)]
verus! {

impl SlotEnd {
    /// A reader at `cut`, which is at or above the floor and the creation, sees the sample.
    pub open spec fn visible(self, cut: u64) -> bool {
        match self {
            SlotEnd::Sealed => false,
            SlotEnd::Live => true,
            SlotEnd::At(at) => cut < at.0,
        }
    }
}

}

impl SlotEnd {
    /// This end after an edit at `at` displaced the sample. An earlier end stands.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self is Live { SlotEnd::At(at) } else { self },
        !(self matches SlotEnd::At(first) && at.0 < first.0)
            ==> forall|cut: u64| #[trigger] out.visible(cut) == (self.visible(cut) && cut < at.0),
    ))]
    pub fn displaced(self, at: Version) -> Self {
        match self {
            SlotEnd::Live => SlotEnd::At(at),
            SlotEnd::Sealed | SlotEnd::At(_) => self,
        }
    }

    /// This end once the floor is `floor`, which absorbs what was displaced by then.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|cut: u64| floor.0 <= cut ==> #[trigger] out.visible(cut) == self.visible(cut),
        out matches SlotEnd::At(at) ==> floor.0 < at.0 && self == out,
    ))]
    pub fn above(self, floor: Version) -> Self {
        match self {
            SlotEnd::At(at) => if at.0 > floor.0 { self } else { SlotEnd::Sealed },
            SlotEnd::Live | SlotEnd::Sealed => self,
        }
    }

    /// Whether the edit at `at` is the one that displaced the sample first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == SlotEnd::At(at))))]
    pub fn is_at(self, at: Version) -> bool {
        match self {
            SlotEnd::At(first) => first.0 == at.0,
            SlotEnd::Live | SlotEnd::Sealed => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Sealed)))]
    pub fn is_sealed(self) -> bool { matches!(self, SlotEnd::Sealed) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Live)))]
    pub fn is_live(self) -> bool { matches!(self, SlotEnd::Live) }
}

/// Whether a mask at `at` can stand in a block made at `created` of a history that is retained from `floor` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor.0 < at.0 && created.0 < at.0)))]
pub fn mask_follows(at: Version, floor: Version, created: Version) -> bool { at.0 > floor.0 && at.0 > created.0 }

/// The end of every slot of one block.
pub struct SlotEnds {
    ends: Vec<SlotEnd>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl SlotEnds {
    pub closed spec fn view(&self) -> Seq<SlotEnd> { self.ends@ }
}

}

impl SlotEnds {
    /// `count` slots that no edit displaced.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.view().len() == count,
        forall|i: int| 0 <= i < count ==> #[trigger] out.view()[i] == SlotEnd::Live,
    ))]
    pub fn live(count: usize) -> Self {
        let mut ends = Vec::with_capacity(count);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ends@.len() <= count,
                forall|i: int| 0 <= i < ends@.len() ==> #[trigger] ends@[i] == SlotEnd::Live,
            decreases count - ends@.len(),
        ))]
        while ends.len() < count { ends.push(SlotEnd::Live); }
        Self { ends }
    }

    /// Marks a slot of the base mask.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires (slot as int) < old(self).view().len(),
        ensures final(self).view() == old(self).view().update(slot as int, SlotEnd::Sealed),
    ))]
    pub fn seal(&mut self, slot: u32) { self.ends[slot as usize] = SlotEnd::Sealed; }

    /// Marks a slot of the mask at `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires (slot as int) < old(self).view().len(),
        ensures
            final(self).view().len() == old(self).view().len(),
            final(self).view()[slot as int]
                == if old(self).view()[slot as int] is Live { SlotEnd::At(at) } else { old(self).view()[slot as int] },
            forall|i: int| 0 <= i < old(self).view().len() && i != slot
                ==> #[trigger] final(self).view()[i] == old(self).view()[i],
    ))]
    pub fn displace(&mut self, slot: u32, at: Version) {
        let end = self.ends[slot as usize].displaced(at);
        self.ends[slot as usize] = end;
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires slot < self.view().len(), ensures out == self.view()[slot as int],
    ))]
    pub fn of(&self, slot: usize) -> SlotEnd { self.ends[slot] }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.view()))]
    pub fn into_slots(self) -> Vec<SlotEnd> { self.ends }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_first_displacement_of_a_slot_stands() {
        let mut ends = SlotEnds::live(3);
        ends.seal(0);
        for slot in [0, 1] { ends.displace(slot, Version(4)); }
        ends.displace(1, Version(6));
        assert_eq!(ends.into_slots(), [SlotEnd::Sealed, SlotEnd::At(Version(4)), SlotEnd::Live]);
    }

    #[test]
    fn a_floor_absorbs_what_was_displaced_by_then() {
        let end = SlotEnd::At(Version(4));
        assert_eq!((end.above(Version(3)), end.above(Version(4))), (end, SlotEnd::Sealed));
        assert!(end.is_at(Version(4)) && !end.is_at(Version(5)) && !SlotEnd::Live.is_at(Version(4)));
        assert!(mask_follows(Version(5), Version(4), Version(3)));
        assert!(!mask_follows(Version(4), Version(4), Version(3)) && !mask_follows(Version(5), Version(3), Version(5)));
    }
}
