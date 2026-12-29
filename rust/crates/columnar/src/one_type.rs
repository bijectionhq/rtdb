//! Whether the cells of a new column have one type, and which.
//!
//! A column of scalars has one type and offsets of 32 bits. Its cells are told one after another: all that are not null
//! must have the same type, one null makes the column nullable, and the bytes of all texts together must have an offset.
//!
//! `verification/verus/one_type` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most bytes that the offsets of one column reach.
pub const MOST_BYTES: usize = 0x7fff_ffff;

/// What the cells so far say of their column.
pub struct OneType<T> { ty: Option<T>, nullable: bool, room: usize }

#[cfg(verus_keep_ghost)]
verus! {

/// The type of a cell, or none for a null, and its bytes.
pub type Told<T> = (Option<T>, int);

#[verifier::opaque]
pub open spec fn bytes_of<T>(cells: Seq<Told<T>>) -> int
    decreases cells.len(),
{
    if cells.len() == 0 { 0 } else { bytes_of(cells.drop_last()) + cells.last().1 }
}

/// Every cell that is no null has the type `ty`.
pub open spec fn all_of<T>(ty: T, cells: Seq<Told<T>>) -> bool {
    forall|at: int| 0 <= at < cells.len() ==> ((#[trigger] cells[at]).0 matches Some(own) ==> own == ty)
}

pub open spec fn has_null<T>(cells: Seq<Told<T>>) -> bool {
    exists|at: int| 0 <= at < cells.len() && (#[trigger] cells[at]).0 is None
}

pub open spec fn has<T>(ty: T, cells: Seq<Told<T>>) -> bool {
    exists|at: int| 0 <= at < cells.len() && (#[trigger] cells[at]).0 == Some(ty)
}

/// One column can hold the cells.
pub open spec fn one_column<T>(cells: Seq<Told<T>>) -> bool {
    bytes_of(cells) <= MOST_BYTES && forall|ty: T| #[trigger] has(ty, cells) ==> all_of(ty, cells)
}

impl<T> OneType<T> {
    pub closed spec fn tells(self, cells: Seq<Told<T>>) -> bool {
        &&& self.room == MOST_BYTES - bytes_of(cells)
        &&& self.nullable == has_null(cells)
        &&& match self.ty {
            Some(ty) => has(ty, cells) && all_of(ty, cells),
            None => forall|at: int| 0 <= at < cells.len() ==> (#[trigger] cells[at]).0 is None,
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> OneType<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.tells(Seq::empty())))]
    pub fn new() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes_of(Seq::<Told<T>>::empty()) == 0) by { reveal(bytes_of); } }
        Self { ty: None, nullable: false, room: MOST_BYTES }
    }

    /// Tells of one more cell. `false` where no one column holds it with the cells before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
            forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == (*a == *b),
        ensures
            forall|cells: Seq<Told<T>>| #[trigger] old(self).tells(cells) ==> {
                &&& out == one_column(cells.push((cell, bytes as int)))
                &&& out ==> final(self).tells(cells.push((cell, bytes as int)))
            },
    ))]
    pub fn take<F: Fn(&T, &T) -> bool>(&mut self, cell: Option<T>, bytes: usize, same: F) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
            let ghost told = cell;
        }
        if bytes > self.room {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|cells: Seq<Told<T>>| #[trigger] before.tells(cells) implies
                    !one_column(cells.push((told, bytes as int))) by {
                    let all = cells.push((told, bytes as int));
                    assert(all.drop_last() =~= cells);
                    assert(bytes_of(all) == bytes_of(cells) + bytes) by { reveal(bytes_of); }
                }
            }
            return false;
        }
        let fits = match (&self.ty, &cell) { (Some(ty), Some(own)) => same(ty, own), _ => true };
        if !fits {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|cells: Seq<Told<T>>| #[trigger] before.tells(cells) implies
                    !one_column(cells.push((told, bytes as int))) by {
                    let all = cells.push((told, bytes as int));
                    assert(all.drop_last() =~= cells);
                    let ty = before.ty->0;
                    let at = choose|at: int| 0 <= at < cells.len() && (#[trigger] cells[at]).0 == Some(ty);
                    assert(all[at].0 == Some(ty));
                    assert(has(ty, all));
                    assert(all[cells.len() as int].0 == told);
                    assert(!all_of(ty, all));
                }
            }
            return false;
        }
        self.room = self.room - bytes;
        match cell {
            Some(own) => { self.ty = Some(own); }
            None => { self.nullable = true; }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Seq<Told<T>>| #[trigger] before.tells(cells) implies
                self.tells(cells.push((told, bytes as int))) && one_column(cells.push((told, bytes as int))) by {
                let all = cells.push((told, bytes as int));
                assert(all.drop_last() =~= cells);
                assert(all.last() == (told, bytes as int));
                assert(bytes_of(all) == bytes_of(cells) + bytes) by { reveal(bytes_of); }
                assert forall|at: int| 0 <= at < cells.len() implies #[trigger] all[at] == cells[at] by {}
                let last = cells.len() as int;
                assert(all[last].0 == told);
                if has_null(cells) {
                    let at = choose|at: int| 0 <= at < cells.len() && (#[trigger] cells[at]).0 is None;
                    assert(all[at].0 is None);
                }
                if before.ty is Some && told is None {
                    let at = choose|at: int| 0 <= at < cells.len() && (#[trigger] cells[at]).0 == before.ty;
                    assert(all[at].0 == before.ty);
                }
                assert(self.tells(all));
                assert forall|ty: T| #[trigger] has(ty, all) implies all_of(ty, all) by {
                    let at = choose|at: int| 0 <= at < all.len() && (#[trigger] all[at]).0 == Some(ty);
                    assert(self.ty == Some(ty));
                }
            }
        }
        true
    }

    /// The type of the cells, or none where all are null, and whether one is null.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|cells: Seq<Told<T>>| #[trigger] self.tells(cells) ==> {
                &&& out.1 == has_null(cells)
                &&& out.0 matches Some(ty) ==> has(ty, cells) && all_of(ty, cells)
                &&& out.0 is None ==> forall|at: int| 0 <= at < cells.len() ==> (#[trigger] cells[at]).0 is None
            },
    ))]
    pub fn told(self) -> (Option<T>, bool) { (self.ty, self.nullable) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn told(cells: &[(Option<char>, usize)]) -> Option<(Option<char>, bool)> {
        let mut one = OneType::new();
        cells.iter().all(|&(cell, bytes)| one.take(cell, bytes, |a, b| a == b)).then(|| one.told())
    }

    #[test]
    fn cells_of_one_type_make_a_column() {
        assert_eq!(told(&[]), Some((None, false)));
        assert_eq!(told(&[(None, 0)]), Some((None, true)));
        assert_eq!(told(&[(None, 0), (Some('a'), 1), (Some('a'), 2)]), Some((Some('a'), true)));
        assert_eq!(told(&[(Some('a'), 0), (None, 0), (Some('b'), 0)]), None);
        assert_eq!(told(&[(Some('a'), MOST_BYTES), (Some('a'), 0)]), Some((Some('a'), false)));
        assert_eq!(told(&[(Some('a'), MOST_BYTES), (Some('a'), 1)]), None);
    }
}
