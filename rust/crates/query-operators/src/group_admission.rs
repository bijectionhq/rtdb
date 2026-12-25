//! Which keys of a grouping are held in memory, and which go to disk with all their rows.
//!
//! A row of a group that is held is folded into it, also after the room is used up. A new key is held while there is room for
//! it. The first key without room closes the admission for good: were a later key held again, a key whose first rows are on
//! disk could be held as well, and its rows would give two groups. The law GROUP-ADMISSION-1 in Verus area `group_admission`
//! says that all rows of a key are in one place, whatever is measured between two batches.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

impl Admission {
    /// The admission after a new key that takes `bytes`.
    pub open spec fn grown(self, first: bool, bytes: usize) -> Admission {
        match self {
            Admission::Room(left) if first || bytes <= left =>
                Admission::Room(if bytes <= left { (left - bytes) as usize } else { 0 }),
            Admission::Room(_) => Admission::Closed,
            _ => self,
        }
    }
}

}

#[derive(Clone, Copy)]
pub enum Admission {
    /// Every key is held, because there is no disk to go to.
    Free,
    /// Keys are held within so many bytes.
    Room(usize),
    /// A key went to disk, so each new one does.
    Closed,
}

impl Admission {
    /// The admission for the next batch, for which `room` bytes are free.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (match self { Admission::Room(_) => Admission::Room(room), _ => self }),
    ))]
    pub fn measured(self, room: usize) -> Self {
        match self {
            Self::Room(_) => Self::Room(room),
            Self::Free => Self::Free,
            Self::Closed => Self::Closed,
        }
    }

    /// The admission after a new key that takes `bytes`. The key is held unless this is closed. The first group is held
    /// also without room, so that each pass over a file on disk holds one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.grown(first, bytes)))]
    pub fn after(self, first: bool, bytes: usize) -> Self {
        match self {
            Self::Room(left) if bytes <= left => Self::Room(left - bytes),
            Self::Room(_) if first => Self::Room(0),
            Self::Room(_) => Self::Closed,
            Self::Free => Self::Free,
            Self::Closed => Self::Closed,
        }
    }

    /// What becomes of one row: the admission behind it, and whether it is held. `begins` says that no row of its key was held
    /// before, `first` that there is no group yet, and `bytes` what a new group of its key takes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !begins ==> out == (self, true),
            begins ==> out.0 == self.grown(first, bytes) && out.1 == !(out.0 is Closed),
    ))]
    pub fn takes(self, begins: bool, first: bool, bytes: usize) -> (Self, bool) {
        if !begins { return (self, true); }
        let behind = self.after(first, bytes);
        (behind, !behind.is_closed())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Closed)))]
    pub fn is_closed(self) -> bool { matches!(self, Self::Closed) }

    /// The bytes that new groups may take, or `None` without a bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (match self {
            Admission::Free => None::<usize>,
            Admission::Room(left) => Some(left),
            Admission::Closed => Some(0),
        }),
    ))]
    pub fn room(self) -> Option<usize> {
        match self {
            Self::Free => None,
            Self::Room(left) => Some(left),
            Self::Closed => Some(0),
        }
    }
}
