//! Where the slots of one transaction block end: the first version whose edit displaced each sample.
//!
//! The base mask holds displacements that the floor absorbed, and its slots stay sealed. A later mask that repeats a slot
//! changes nothing at any cut, so the first one counts. The Verus area `slot_end` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

    /// This end in a history whose floor is `floor`.
    pub open spec fn absorbed(self, floor: u64) -> SlotEnd {
        if self matches SlotEnd::At(at) && at.0 <= floor { SlotEnd::Sealed } else { self }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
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
        out == self.absorbed(floor.0),
    ))]
    pub fn above(self, floor: Version) -> Self {
        match self {
            SlotEnd::At(at) => if at.0 > floor.0 { self } else { SlotEnd::Sealed },
            SlotEnd::Live | SlotEnd::Sealed => self,
        }
    }

    /// The one retained commit that can have ended the sample, in a history retained from `floor` on. The edits of the floor
    /// commit are still there, and the floor absorbed the ends that it made.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> self is Live,
        forall|at: Version| at.0 >= floor.0 && self == #[trigger] SlotEnd::At(at).absorbed(floor.0) ==> out == Some(at),
    ))]
    pub fn told(self, floor: Version) -> Option<Version> {
        match self {
            SlotEnd::At(at) => Some(at),
            SlotEnd::Sealed => Some(floor),
            SlotEnd::Live => None,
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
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

/// The masks of one block that is written again, by the new places of its samples.
pub struct SlotMasks {
    /// The places that the floor absorbed: hidden at every cut.
    pub sealed: Vec<u32>,
    /// The places that a later edit displaced, each with that edit's version.
    pub later: Vec<(Version, u32)>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The masks hide the sample at `slot` from a reader at `cut`.
pub open spec fn masked(sealed: Seq<u32>, later: Seq<(Version, u32)>, slot: int, cut: u64) -> bool {
    ||| exists|k: int| 0 <= k < sealed.len() && #[trigger] sealed[k] as int == slot
    ||| exists|k: int| 0 <= k < later.len() && (#[trigger] later[k]).1 as int == slot && later[k].0.0 <= cut
}

proof fn sealed_grows(sealed: Seq<u32>, later: Seq<(Version, u32)>, new: u32, slot: int, cut: u64)
    ensures masked(sealed.push(new), later, slot, cut) == (masked(sealed, later, slot, cut) || new as int == slot),
{
    let grown = sealed.push(new);
    assert(grown[sealed.len() as int] == new);
    assert forall|k: int| 0 <= k < sealed.len() implies #[trigger] grown[k] == sealed[k] by {}
    if exists|k: int| 0 <= k < sealed.len() && #[trigger] sealed[k] as int == slot {
        let k = choose|k: int| 0 <= k < sealed.len() && #[trigger] sealed[k] as int == slot;
        assert(grown[k] as int == slot);
    }
    if exists|k: int| 0 <= k < grown.len() && #[trigger] grown[k] as int == slot {
        let k = choose|k: int| 0 <= k < grown.len() && #[trigger] grown[k] as int == slot;
        if k < sealed.len() { assert(sealed[k] as int == slot); }
    }
}

proof fn later_grows(sealed: Seq<u32>, later: Seq<(Version, u32)>, new: (Version, u32), slot: int, cut: u64)
    ensures masked(sealed, later.push(new), slot, cut)
        == (masked(sealed, later, slot, cut) || (new.1 as int == slot && new.0.0 <= cut)),
{
    let grown = later.push(new);
    assert(grown[later.len() as int] == new);
    assert forall|k: int| 0 <= k < later.len() implies #[trigger] grown[k] == later[k] by {}
    if exists|k: int| 0 <= k < later.len() && (#[trigger] later[k]).1 as int == slot && later[k].0.0 <= cut {
        let k = choose|k: int| 0 <= k < later.len() && (#[trigger] later[k]).1 as int == slot && later[k].0.0 <= cut;
        assert(grown[k].1 as int == slot);
    }
    if exists|k: int| 0 <= k < grown.len() && (#[trigger] grown[k]).1 as int == slot && grown[k].0.0 <= cut {
        let k = choose|k: int| 0 <= k < grown.len() && (#[trigger] grown[k]).1 as int == slot && grown[k].0.0 <= cut;
        if k < later.len() { assert(later[k].1 as int == slot); }
    }
}

}

/// The masks of a block whose samples now stand in the order of `ends`, at a floor that absorbs what was displaced by then.
/// At every cut from the floor on, exactly the samples that were hidden before are hidden. There are none for more samples
/// than a mask can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None ==> ends@.len() > u32::MAX,
    out matches Some(masks) ==> {
        &&& forall|k: int| 0 <= k < masks.sealed@.len() ==> (#[trigger] masks.sealed@[k]) < ends@.len()
        &&& forall|k: int| 0 <= k < masks.later@.len() ==> (#[trigger] masks.later@[k]).1 < ends@.len()
        &&& forall|slot: int, cut: u64| 0 <= slot < ends@.len() && floor.0 <= cut
            ==> #[trigger] masked(masks.sealed@, masks.later@, slot, cut) == !ends@[slot].visible(cut)
    },
))]
pub fn masks(ends: &[SlotEnd], floor: Version) -> Option<SlotMasks> {
    if ends.len() > u32::MAX as usize { return None; }
    let mut sealed: Vec<u32> = Vec::new();
    let mut later: Vec<(Version, u32)> = Vec::new();
    let mut slot = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            slot <= ends@.len() <= u32::MAX,
            forall|k: int| 0 <= k < sealed@.len() ==> (#[trigger] sealed@[k]) < slot,
            forall|k: int| 0 <= k < later@.len() ==> (#[trigger] later@[k]).1 < slot,
            forall|i: int, cut: u64| 0 <= i < slot && floor.0 <= cut
                ==> #[trigger] masked(sealed@, later@, i, cut) == !ends@[i].visible(cut),
        decreases ends@.len() - slot,
    ))]
    while slot < ends.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was_sealed = sealed@; let ghost was_later = later@; }
        let end = ends[slot].above(floor);
        match end {
            SlotEnd::Live => {}
            SlotEnd::Sealed => sealed.push(slot as u32),
            SlotEnd::At(at) => later.push((at, slot as u32)),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, cut: u64| 0 <= i < slot + 1 && floor.0 <= cut implies
                #[trigger] masked(sealed@, later@, i, cut) == !ends@[i].visible(cut) by {
                match end {
                    SlotEnd::Live => {}
                    SlotEnd::Sealed => { sealed_grows(was_sealed, was_later, slot as u32, i, cut); }
                    SlotEnd::At(at) => { later_grows(was_sealed, was_later, (at, slot as u32), i, cut); }
                }
                if i < slot {
                    assert(masked(was_sealed, was_later, i, cut) == !ends@[i].visible(cut));
                } else {
                    assert(!masked(was_sealed, was_later, i, cut));
                    assert(end.visible(cut) == ends@[i].visible(cut));
                }
            }
        }
        slot += 1;
    }
    Some(SlotMasks { sealed, later })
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
    fn a_block_written_again_hides_the_same_samples_at_their_new_places() {
        let ends = [SlotEnd::Live, SlotEnd::At(Version(4)), SlotEnd::Sealed, SlotEnd::At(Version(6))];
        let masks = masks(&ends, Version(4)).unwrap();
        assert_eq!((masks.sealed, masks.later), (vec![1, 2], vec![(Version(6), 3)]));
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
