//! What one volatile expression gave for the rows of a page.
//!
//! A page in which a value fails is asked again, row by row or for the rows that are left, and a form that reads an operand
//! twice asks for it twice. Each such question gets the first draw of the row: [`Draws::ask`] draws only for the rows that
//! have none. The Verus area is `draw_once`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The draws of one expression for the rows of one page, in the pieces that they were drawn in. `P` holds the values of a piece.
pub struct Draws<P> {
    /// For each row its piece and its position in it.
    places: Vec<Option<(usize, usize)>>,
    /// The rows of each piece and their values.
    pieces: Vec<(Vec<usize>, P)>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<P> Draws<P> {
    /// Where the draw of a row stands.
    pub closed spec fn place(self, row: int) -> Option<(usize, usize)> {
        if 0 <= row < self.places@.len() { self.places@[row] } else { None }
    }

    /// The pieces, each with its rows.
    pub closed spec fn drawn(self) -> Seq<(Vec<usize>, P)> { self.pieces@ }

    /// The place of a row is one that was drawn for this row.
    pub closed spec fn well(self) -> bool {
        forall|row: int| #[trigger] self.place(row) matches Some(at)
            ==> at.0 < self.pieces@.len() && at.1 < self.pieces@[at.0 as int].0@.len()
                && self.pieces@[at.0 as int].0@[at.1 as int] == row
    }

    /// `rows` are some of `asked`, and none of them has a draw.
    pub open spec fn undrawn_of(self, asked: Seq<usize>, rows: Seq<usize>) -> bool {
        forall|i: int| 0 <= i < rows.len() ==> asked.contains(#[trigger] rows[i]) && self.place(rows[i] as int) is None
    }

    /// Every draw of `before` stands where it stood.
    pub open spec fn keeps(self, before: Self) -> bool {
        &&& forall|row: int| before.place(row) is Some ==> #[trigger] self.place(row) == before.place(row)
        &&& before.drawn().is_prefix_of(self.drawn())
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::indexing_slicing, reason = "Each index stands below a length that was read, and a place names a piece that was kept.")]
impl<P> Draws<P> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), out.drawn().len() == 0, forall|row: int| #[trigger] out.place(row) is None,
    ))]
    pub fn new() -> Self { Self { places: Vec::new(), pieces: Vec::new() } }

    /// The piece and the position of the draw of each of `rows`. `draw` gives the values of the rows that have no draw yet, and
    /// is not called where each row has one. Where it fails nothing is kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).well(),
            forall|fresh: &[usize]| fresh@.len() > 0 && old(self).undrawn_of(rows@, fresh@) ==> #[trigger] call_requires(draw, (fresh,)),
        ensures
            final(self).well(),
            final(self).keeps(*old(self)),
            out matches Ok(places) ==> places@.len() == rows@.len()
                && forall|i: int| 0 <= i < rows@.len() ==> final(self).place(#[trigger] rows@[i] as int) == Some(places@[i]),
            out is Err ==> final(self).drawn() == old(self).drawn(),
    ))]
    pub fn ask<E, F: FnOnce(&[usize]) -> Result<P, E>>(&mut self, rows: &[usize], draw: F) -> Result<Vec<(usize, usize)>, E> {
        let fresh = self.undrawn(rows);
        if fresh.len() > 0 {
            match draw(fresh.as_slice()) {
                Ok(piece) => self.keep(fresh, piece),
                Err(error) => return Err(error),
            }
        }
        Ok(self.found(rows))
    }

    /// The values of a piece that [`Self::ask`] named.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(values) => piece < self.drawn().len() && *values == self.drawn()[piece as int].1,
            None => piece >= self.drawn().len(),
        },
    ))]
    pub fn piece(&self, piece: usize) -> Option<&P> {
        if piece < self.pieces.len() { Some(&self.pieces[piece].1) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.place(row as int)))]
    fn at(&self, row: usize) -> Option<(usize, usize)> {
        if row < self.places.len() { self.places[row] } else { None }
    }

    /// Those of `rows` that have no draw.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.undrawn_of(rows@, out@),
            forall|i: int| 0 <= i < rows@.len() && self.place(#[trigger] rows@[i] as int) is None ==> out@.contains(rows@[i]),
    ))]
    fn undrawn(&self, rows: &[usize]) -> Vec<usize> {
        let mut fresh: Vec<usize> = Vec::new();
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= rows@.len(),
                self.undrawn_of(rows@, fresh@),
                forall|k: int| 0 <= k < i && self.place(#[trigger] rows@[k] as int) is None ==> fresh@.contains(rows@[k]),
            decreases rows@.len() - i,
        ))]
        while i < rows.len() {
            let row = rows[i];
            if self.at(row).is_none() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let longer = fresh@.push(row);
                    assert(rows@[i as int] == row);
                    assert(longer[fresh@.len() as int] == row);
                    assert forall|k: int| 0 <= k < i + 1 && self.place(#[trigger] rows@[k] as int) is None
                        implies longer.contains(rows@[k]) by {
                        if k < i {
                            let j = choose|j: int| 0 <= j < fresh@.len() && fresh@[j] == rows@[k];
                            assert(longer[j] == rows@[k]);
                        }
                    }
                }
                fresh.push(row);
            }
            i += 1;
        }
        fresh
    }

    /// Makes room for the place of `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            row < final(self).places@.len(),
            final(self).pieces@ == old(self).pieces@,
            forall|other: int| #[trigger] final(self).place(other) == old(self).place(other),
    ))]
    fn reach(&mut self, row: usize) {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.pieces@ == old(self).pieces@,
                old(self).places@.len() <= self.places@.len(),
                forall|other: int| #[trigger] self.place(other) == old(self).place(other),
            decreases row + 1 - self.places@.len(),
        ))]
        while self.places.len() <= row {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = *self; }
            self.places.push(None);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: int| #[trigger] self.place(other) == old(self).place(other) by {
                    assert(before.place(other) == old(self).place(other));
                    if 0 <= other < before.places@.len() { assert(self.places@[other] == before.places@[other]); }
                }
            }
        }
    }

    /// Keeps the values of `fresh`, rows without a draw.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).well(),
            forall|i: int| 0 <= i < fresh@.len() ==> old(self).place(#[trigger] fresh@[i] as int) is None,
        ensures
            final(self).well(),
            final(self).keeps(*old(self)),
            forall|i: int| 0 <= i < fresh@.len() ==> final(self).place(#[trigger] fresh@[i] as int) is Some,
    ))]
    fn keep(&mut self, fresh: Vec<usize>, piece: P) {
        let new = self.pieces.len();
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= fresh@.len(),
                new == old(self).pieces@.len(),
                self.pieces@ == old(self).pieces@,
                old(self).well(),
                forall|k: int| 0 <= k < fresh@.len() ==> old(self).place(#[trigger] fresh@[k] as int) is None,
                forall|row: int| old(self).place(row) is Some ==> #[trigger] self.place(row) == old(self).place(row),
                forall|row: int| #[trigger] self.place(row) matches Some(at) ==> old(self).place(row) == Some(at)
                    || at.0 == new && at.1 < i && fresh@[at.1 as int] == row,
                forall|k: int| 0 <= k < i ==> self.place(#[trigger] fresh@[k] as int) is Some,
            decreases fresh@.len() - i,
        ))]
        while i < fresh.len() {
            let row = fresh[i];
            self.reach(row);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = *self; }
            self.places[row] = Some((new, i));
            #[cfg(verus_keep_ghost)]
            proof! {
                let ghost entry = self.places@[row as int];
                assert(self.places@ == before.places@.update(row as int, entry));
                assert(self.place(row as int) == entry);
                assert forall|other: int| other != row as int implies #[trigger] self.place(other) == before.place(other) by {}
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before_push = *self; }
        self.pieces.push((fresh, piece));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|row: int| #[trigger] self.place(row) == before_push.place(row) by {}
            assert(old(self).drawn().is_prefix_of(self.drawn()));
            assert forall|row: int| #[trigger] self.place(row) is Some implies ({
                let at = self.place(row)->Some_0;
                at.0 < self.pieces@.len() && at.1 < self.pieces@[at.0 as int].0@.len()
                    && self.pieces@[at.0 as int].0@[at.1 as int] == row
            }) by {
                let at = self.place(row)->Some_0;
                assert(before_push.place(row) == Some(at));
                if old(self).place(row) == Some(at) {
                    assert(self.pieces@[at.0 as int] == old(self).pieces@[at.0 as int]);
                } else {
                    assert(at.0 == new);
                    assert(self.pieces@[new as int].0@ == fresh@);
                }
            }
        }
    }

    /// The place of each of `rows`, which all have one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|i: int| 0 <= i < rows@.len() ==> self.place(#[trigger] rows@[i] as int) is Some,
        ensures
            out@.len() == rows@.len(),
            forall|i: int| 0 <= i < rows@.len() ==> self.place(#[trigger] rows@[i] as int) == Some(out@[i]),
    ))]
    fn found(&self, rows: &[usize]) -> Vec<(usize, usize)> {
        let mut places: Vec<(usize, usize)> = Vec::new();
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= rows@.len(),
                places@.len() == i,
                forall|k: int| 0 <= k < rows@.len() ==> self.place(#[trigger] rows@[k] as int) is Some,
                forall|k: int| 0 <= k < i ==> self.place(#[trigger] rows@[k] as int) == Some(places@[k]),
            decreases rows@.len() - i,
        ))]
        while i < rows.len() {
            if let Some(place) = self.at(rows[i]) { places.push(place); }
            i += 1;
        }
        places
    }
}
