//! The bytes that one record still gives to the counts of rows that are due.
//!
//! `verification/verus/due_room` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes that one record still gives to waiting rows.
pub(crate) struct DueRoom {
    /// Without a bound every waiting row is counted: a replay follows its record, and a record without counts says nothing of it.
    left: Option<usize>,
    /// Whether the next row is counted however large it is, so that a large row does not wait for ever.
    any: bool,
    counted: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl DueRoom {
    /// The bytes that are left, or none without a bound.
    pub closed spec fn remains(self) -> Option<usize> { self.left }
    /// The next row is taken whatever its size.
    pub closed spec fn takes_any(self) -> bool { self.any }
    pub closed spec fn has_counted(self) -> bool { self.counted }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DueRoom {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.remains() is None, !out.has_counted()))]
    pub(crate) fn unbounded() -> Self { Self { left: None, any: false, counted: false } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.remains() == Some(0usize), !out.takes_any(), !out.has_counted()))]
    pub(crate) fn none() -> Self { Self { left: Some(0), any: false, counted: false } }

    /// Room for `bytes`, or for one row that is larger.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.remains() == Some(bytes), out.takes_any(), !out.has_counted()))]
    pub(crate) fn of(bytes: usize) -> Self { Self { left: Some(bytes), any: true, counted: false } }

    /// Whether a waiting row was counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_counted()))]
    pub(crate) fn counted(&self) -> bool { self.counted }

    /// Whether a row can still be taken, however small.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures !out <==> !self.takes_any() && self.remains() == Some(0usize),
    ))]
    pub(crate) fn is_open(&self) -> bool {
        match self.left {
            Some(left) => self.any || left > 0,
            None => true,
        }
    }

    /// Takes the room of a row of `bytes`, or changes nothing where it does not fit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !out ==> *final(self) == *old(self) && !old(self).takes_any()
                && old(self).remains() is Some && old(self).remains()->0 < bytes,
            out ==> final(self).has_counted() && !final(self).takes_any()
                && (final(self).remains() is None <==> old(self).remains() is None),
            out && old(self).remains() is Some ==> final(self).remains()->0 ==
                if bytes <= old(self).remains()->0 { old(self).remains()->0 - bytes } else { 0 },
            out && old(self).remains() is Some && old(self).remains()->0 < bytes ==> old(self).takes_any(),
    ))]
    pub(crate) fn take(&mut self, bytes: usize) -> bool {
        if let Some(left) = self.left {
            if bytes > left && !self.any { return false; }
            self.left = Some(left.saturating_sub(bytes));
        }
        self.any = false;
        self.counted = true;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_large_row_is_taken_and_none_after_it() {
        let mut room = DueRoom::of(5);
        assert!(room.take(9) && room.counted() && !room.is_open() && !room.take(1));
        let mut room = DueRoom::of(5);
        assert!(room.take(3) && room.is_open() && !room.take(3) && room.take(2) && !room.is_open());
        let mut nothing = DueRoom::none();
        assert!(!nothing.is_open() && !nothing.take(1) && !nothing.counted());
        let mut unbounded = DueRoom::unbounded();
        assert!(unbounded.take(usize::MAX) && unbounded.is_open() && unbounded.take(usize::MAX));
    }
}
