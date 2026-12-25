//! Cells of any length laid one after another, with the offsets that part them.
//!
//! The first offset is zero, no offset is below the one before it, and the last one is the length of the bytes. The
//! offsets are private, so whoever holds [`PackedCells`] reads each cell whole and can name none outside them. A decoder
//! reads the lengths into [`Cuts`] first, and gets cells only for as many bytes as the lengths add up to.
//! `verification/verus/packed_cells` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The offsets of cells whose bytes are still to come.
pub struct Cuts {
    offsets: Vec<u32>,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PackedCells {
    offsets: Vec<u32>,
    data: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn cuts(offsets: Seq<u32>) -> bool {
    &&& offsets.len() > 0 && offsets[0] == 0
    &&& forall|i: int, j: int| 0 <= i <= j < offsets.len() ==> #[trigger] offsets[i] <= #[trigger] offsets[j]
}

pub open spec fn cells_of(offsets: Seq<u32>, data: Seq<u8>) -> Seq<Seq<u8>> {
    Seq::new((offsets.len() - 1) as nat, |i: int| data.subrange(offsets[i] as int, offsets[i + 1] as int))
}

/// Another cut leaves every cell before it as it was.
proof fn a_cell_is_added(offsets: Seq<u32>, end: u32, data: Seq<u8>, more: Seq<u8>)
    requires cuts(offsets), offsets.last() == data.len(), end == data.len() + more.len(),
    ensures
        cuts(offsets.push(end)),
        cells_of(offsets.push(end), data + more) == cells_of(offsets, data).push(more),
{
    let next = offsets.push(end);
    assert forall|i: int, j: int| 0 <= i <= j < next.len() implies #[trigger] next[i] <= #[trigger] next[j] by {
        assert(offsets[offsets.len() - 1] == offsets.last());
        if i < offsets.len() { assert(offsets[i] <= offsets[offsets.len() - 1]); }
    }
    let all = data + more;
    assert forall|i: int| 0 <= i < offsets.len() implies
        #[trigger] cells_of(next, all)[i] == cells_of(offsets, data).push(more)[i] by {
        if i < offsets.len() - 1 {
            assert(offsets[i] <= offsets[i + 1]);
            assert(offsets[i + 1] <= offsets[offsets.len() - 1]);
            assert(all.subrange(offsets[i] as int, offsets[i + 1] as int)
                =~= data.subrange(offsets[i] as int, offsets[i + 1] as int));
        } else {
            assert(all.subrange(data.len() as int, all.len() as int) =~= more);
        }
    }
    assert(cells_of(next, all) =~= cells_of(offsets, data).push(more));
}

impl Cuts {
    pub closed spec fn offsets(self) -> Seq<u32> { self.offsets@ }

    pub closed spec fn well(self) -> bool { cuts(self.offsets@) }
}

impl PackedCells {
    pub closed spec fn cells(self) -> Seq<Seq<u8>> { cells_of(self.offsets@, self.data@) }

    pub closed spec fn bytes(self) -> Seq<u8> { self.data@ }

    pub closed spec fn well(self) -> bool { cuts(self.offsets@) && self.offsets@.last() == self.data@.len() }

    pub closed spec fn ends(self) -> Seq<u32> { self.offsets@ }

    /// The cells are the bytes between the offsets.
    pub proof fn its_cells_are_cut_from_its_bytes(self)
        requires self.well(),
        ensures
            cuts(self.ends()), self.ends().last() == self.bytes().len(),
            self.cells() == cells_of(self.ends(), self.bytes()),
    {}
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cuts {
    /// No cell yet, with room for `cells`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.offsets() == seq![0u32]))]
    pub fn new(cells: usize) -> Cuts {
        let mut offsets: Vec<u32> = Vec::with_capacity(cells.saturating_add(1));
        offsets.push(0);
        #[cfg(verus_keep_ghost)]
        proof! { assert(offsets@ =~= seq![0u32]); }
        Cuts { offsets }
    }

    /// The bytes that the cells cover.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.offsets().last()))]
    pub fn total(&self) -> u32 { self.offsets[self.offsets.len() - 1] }

    /// Adds a cell of `length` bytes. `false`, and nothing is added, where the cells would cover more bytes than an
    /// offset can name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out <==> old(self).offsets().last() + length <= u32::MAX,
            out ==> final(self).offsets() == old(self).offsets().push((old(self).offsets().last() + length) as u32),
            !out ==> final(self).offsets() == old(self).offsets(),
    ))]
    pub fn push(&mut self, length: u32) -> bool {
        match self.total().checked_add(length) {
            Some(end) => {
                self.offsets.push(end);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let before = old(self).offsets@;
                    assert forall|i: int, j: int| 0 <= i <= j < self.offsets@.len() implies
                        #[trigger] self.offsets@[i] <= #[trigger] self.offsets@[j] by {
                        if i < before.len() { assert(before[i] <= before[before.len() - 1]); }
                    }
                }
                true
            }
            None => false,
        }
    }

    /// The cells over `data`, or `None` where their lengths do not add up to its length.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out is Some <==> data@.len() == self.offsets().last(),
            out matches Some(cells) ==> cells.well() && cells.cells() == cells_of(self.offsets(), data@),
    ))]
    pub fn over(self, data: &[u8]) -> Option<PackedCells> {
        if data.len() != self.total() as usize { return None; }
        let mut kept = Vec::with_capacity(data.len());
        kept.extend_from_slice(data);
        #[cfg(verus_keep_ghost)]
        proof! { assert(kept@ =~= data@); }
        Some(PackedCells { offsets: self.offsets, data: kept })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PackedCells {
    /// No cell yet, with room for `cells` cells of `bytes` bytes in all.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.cells() == Seq::<Seq<u8>>::empty()))]
    pub fn with_capacity(cells: usize, bytes: usize) -> PackedCells {
        let out = PackedCells { offsets: Cuts::new(cells).offsets, data: Vec::with_capacity(bytes) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.cells() =~= Seq::<Seq<u8>>::empty()); }
        out
    }

    /// Adds a cell after the others. `false`, and nothing is added, where the cells would hold more bytes than an offset
    /// can name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out ==> final(self).cells() == old(self).cells().push(cell@),
            !out ==> final(self).cells() == old(self).cells(),
    ))]
    pub fn push(&mut self, cell: &[u8]) -> bool {
        let held = self.data.len();
        if cell.len() > u32::MAX as usize - held { return false; }
        let end = (held + cell.len()) as u32;
        self.data.extend_from_slice(cell);
        self.offsets.push(end);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.data@ =~= old(self).data@ + cell@);
            a_cell_is_added(old(self).offsets@, end, old(self).data@, cell@);
        }
        true
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.cells().len()))]
    pub fn len(&self) -> usize { self.offsets.len() - 1 }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == (self.cells().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.offsets.len() == 1 }

    /// The cell at `at`, or `None` past the last one.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out is Some <==> at < self.cells().len(),
            out matches Some(cell) ==> cell@ == self.cells()[at as int],
    ))]
    pub fn get(&self, at: usize) -> Option<&[u8]> {
        if at >= self.offsets.len() - 1 { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.offsets@[at as int] <= self.offsets@[at + 1]);
            assert(self.offsets@[at + 1] <= self.offsets@[self.offsets@.len() - 1]);
        }
        let data = self.data.as_slice();
        Some(&data[self.offsets[at] as usize..self.offsets[at + 1] as usize])
    }

    /// Every cell's bytes, in order.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub fn data(&self) -> &[u8] { self.data.as_slice() }

    /// Where each cell begins, and behind them where the last one ends.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.ends()))]
    pub fn offsets(&self) -> &[u32] { self.offsets.as_slice() }

    /// The offsets and the bytes, for a reader that holds them in the same form.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            cells_of(out.0@, out.1@) == self.cells(),
            out.1@ == self.bytes(),
            self.well() ==> cuts(out.0@) && out.0@.last() == out.1@.len(),
    ))]
    pub fn into_parts(self) -> (Vec<u32>, Vec<u8>) { (self.offsets, self.data) }
}

#[cfg(test)]
mod tests {
    use super::{Cuts, PackedCells};

    #[test]
    fn cells_read_back_and_none_lies_outside() {
        let mut cells = PackedCells::with_capacity(3, 5);
        assert_eq!((cells.len(), cells.get(0)), (0, None));
        for cell in [&b"abc"[..], b"", b"de"] { assert!(cells.push(cell)); }
        assert_eq!((0..5).map(|at| cells.get(at)).collect::<Vec<_>>(), [Some(&b"abc"[..]), Some(b""), Some(b"de"), None, None]);

        let mut cuts = Cuts::new(3);
        for length in [3, 0, 2] { assert!(cuts.push(length)); }
        assert_eq!(cuts.over(b"abcde"), Some(cells));
    }

    #[test]
    fn lengths_that_do_not_add_up_give_no_cells() {
        for data in [&b"abcd"[..], b"abcdef"] {
            let mut cuts = Cuts::new(1);
            assert!(cuts.push(5));
            assert_eq!(cuts.over(data), None);
        }
        let mut cuts = Cuts::new(2);
        assert!(cuts.push(u32::MAX));
        assert!(!cuts.push(1));
        assert_eq!(cuts.total(), u32::MAX);
    }
}
