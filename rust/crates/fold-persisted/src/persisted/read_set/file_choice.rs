#![allow(unexpected_cfgs)]

//! Which files a read opens.
//!
//! A read leaves out a file by its date, by its partition, by its last commit or by the ids that it may hold. A file left out
//! by mistake hides its versions from every history, so [`kept`] keeps each file with a version that the read needs. The
//! Verus area `iid_bounds` mounts this file. Lean `RTDB.Read.FileReach` takes the files that a read opens from here.

use rtdb_format::page_walk::{Bounds, Selection, leaves_out};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_format::page_walk::{Selects, Stores};
use rtdb_value::id::Iid;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Versions {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<F> Versions for F {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Needs<F> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<F, C> Needs<F> for C {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub trait Versions {
    /// The file holds a version of `id` that the commit `at` wrote. `until` is the first instant from which on
    /// it is not current.
    spec fn has(&self, id: Seq<u8>, at: u64, until: i64) -> bool;
}

pub trait Needs<F> {
    /// What the read says of itself is true.
    spec fn sound(&self) -> bool;

    /// The file holds a version that the read needs.
    spec fn needs(&self, file: F) -> bool;
}

impl<'f, F: Versions> Needs<&'f F> for Current {
    open spec fn sound(&self) -> bool { true }

    open spec fn needs(&self, file: &'f F) -> bool {
        exists|id: Seq<u8>, at: u64, until: i64| {
            &&& #[trigger] file.has(id, at, until)
            &&& self.floor matches Some(floor) ==> floor < until
            &&& self.id matches Some(one) ==> one.0@ == id
        }
    }
}

impl<'r, F: Versions + Stores, R: Selects> Needs<F> for Wanted<'r, R> {
    open spec fn sound(&self) -> bool {
        self.points matches Some(few) ==> forall|id: Seq<u8>| #[trigger] self.read.wants(id)
            ==> exists|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id
    }

    open spec fn needs(&self, file: F) -> bool {
        exists|id: Seq<u8>, at: u64, until: i64| {
            &&& #[trigger] file.has(id, at, until)
            &&& file.holds(id)
            &&& self.read.wants(id)
            &&& self.after matches Some(after) ==> after < at
        }
    }
}

pub open spec fn at_or_before(at: u64, last: u64) -> bool { at <= last }

/// What a read relies on of the files that it opens: each one that it needs, and no file besides the given ones.
// lean-link: dated_file = RTDB.Read.CatalogHistory.Kept
pub open spec fn kept_of<F>(files: Seq<F>, out: Seq<F>, needs: spec_fn(F) -> bool) -> bool {
    &&& forall|i: int| 0 <= i < out.len() ==> files.contains(#[trigger] out[i])
    &&& forall|i: int| 0 <= i < files.len() && needs(#[trigger] files[i]) ==> out.contains(files[i])
}

}

/// Whether a file or an archived run whose last commit is `last` may hold a version of the commit `written` or of a later
/// one. One that ends before it is not opened for such a version.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    !out ==> forall|at: u64| written <= at ==> !#[trigger] at_or_before(at, last),
    out ==> at_or_before(written, last),
))]
pub fn reaches(last: u64, written: u64) -> bool { last >= written }

/// Where a file stands: in time by its date, and among the ids by its partition.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Placed: Versions {
    /// Whether the file may hold a version that is current at `floor` or later.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        !out ==> forall|id: Seq<u8>, at: u64, until: i64| #[trigger] self.has(id, at, until) ==> until <= floor,
    ))]
    fn stands_past(&self, floor: i64) -> bool;

    /// Whether the partition of the file has room for `id`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        !out ==> forall|other: Seq<u8>, at: u64, until: i64| #[trigger] self.has(other, at, until) ==> other != id.0@,
    ))]
    fn has_room_for(&self, id: &Iid) -> bool;
}

/// What a file says of its commits.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Written: Versions {
    /// The last commit that wrote a version of the file, where the file knows it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Some(last) ==> forall|id: Seq<u8>, at: u64, until: i64| #[trigger] self.has(id, at, until) ==> at <= last,
    ))]
    fn last_commit(&self) -> Option<u64>;
}

/// What a read asks of a file.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Choice<F>: Needs<F> {
    /// Whether `file` may hold a version that the read needs.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => requires self.sound(), ensures !out ==> !self.needs(file)))]
    fn may_need(&self, file: F) -> bool;
}

/// A read of the versions that are current past `floor`, of the one entity `id` where it names one. Without a floor it
/// reads every version.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct Current {
    pub floor: Option<i64>,
    pub id: Option<Iid>,
}

/// A read of the versions of the ids in `read` that a commit after `after` wrote. `points` are those ids, if they are few.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct Wanted<'r, R> {
    pub read: &'r R,
    pub points: Option<&'r [Iid]>,
    pub after: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'f, F: Placed> Choice<&'f F> for Current {
    fn may_need(&self, file: &'f F) -> bool {
        if let Some(floor) = self.floor {
            if !file.stands_past(floor) { return false; }
        }
        if let Some(id) = &self.id {
            if !file.has_room_for(id) { return false; }
        }
        true
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<F: Written + Bounds, R: Selection> Choice<F> for Wanted<'_, R> {
    fn may_need(&self, file: F) -> bool {
        if let Some(after) = self.after {
            if let Some(last) = file.last_commit() {
                if last <= after { return false; }
            }
        }
        !leaves_out(&file, self.read, self.points)
    }
}

/// The files that a read opens, in their order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires choice.sound(),
    ensures kept_of(files@, out@, |file: F| choice.needs(file)),
))]
pub fn kept<F: Copy, C: Choice<F>>(files: Vec<F>, choice: &C) -> Vec<F> {
    let mut out: Vec<F> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= files@.len(), choice.sound(),
            forall|i: int| 0 <= i < at && choice.needs(#[trigger] files@[i]) ==> out@.contains(files@[i]),
            forall|i: int| 0 <= i < out@.len() ==> files@.contains(#[trigger] out@[i]),
        decreases files@.len() - at,
    ))]
    while at < files.len() {
        let file = files[at];
        if choice.may_need(file) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost before = out@; }
            out.push(file);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(out@[before.len() as int] == files@[at as int]);
                assert forall|i: int| 0 <= i <= at && choice.needs(#[trigger] files@[i]) implies out@.contains(files@[i]) by {
                    if i < at {
                        assert(before.contains(files@[i]));
                        let j = choose|j: int| 0 <= j < before.len() && before[j] == files@[i];
                        assert(out@[j] == files@[i]);
                    }
                }
                assert forall|i: int| 0 <= i < out@.len() implies files@.contains(#[trigger] out@[i]) by {
                    if i < before.len() { assert(out@[i] == before[i]); }
                }
            }
        }
        at += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{Choice, kept};

    struct Below(u8);

    impl Choice<u8> for Below {
        fn may_need(&self, file: u8) -> bool { file < self.0 }
    }

    #[test]
    fn the_needed_files_keep_their_order() {
        assert_eq!(kept(vec![4, 1, 9, 1, 3], &Below(4)), [1, 1, 3]);
        assert!(kept(Vec::new(), &Below(4)).is_empty());
        assert!(kept(vec![4], &Below(0)).is_empty());
    }
}
