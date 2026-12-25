#![allow(unexpected_cfgs)]

//! Which files a read opens.
//!
//! A read leaves out a file by its date, by its partition, by its last commit or by the ids that it may hold. A file left out
//! by mistake hides its versions from every history, so [`kept`] keeps each file with a version that the read needs. The
//! Verus area `iid_bounds` mounts this file. Lean `RTDB.Read.FileReach` takes the files that a read opens from here.

use rtdb_format::page_walk::leaves_out;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_format::page_walk::{holds_bounds, selects};
use rtdb_value::id::Iid;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn at_or_before(at: u64, last: u64) -> bool { at <= last }

/// What a read relies on of the files that it opens: each one that it needs, and no file besides the given ones.
// lean-link: dated_file = RTDB.Read.CatalogHistory.Kept
pub open spec fn kept_of<F>(files: Seq<F>, out: Seq<F>, needs: spec_fn(F) -> bool) -> bool {
    &&& forall|i: int| 0 <= i < out.len() ==> files.contains(#[trigger] out[i])
    &&& forall|i: int| 0 <= i < files.len() && needs(#[trigger] files[i]) ==> out.contains(files[i])
}

pub open spec fn current_needs<F>(
    floor: Option<i64>, id: Option<Iid>, has: spec_fn(F, Seq<u8>, u64, i64) -> bool, file: F,
) -> bool {
    exists|row_id: Seq<u8>, at: u64, until: i64| {
        &&& #[trigger] has(file, row_id, at, until)
        &&& floor matches Some(floor) ==> floor < until
        &&& id matches Some(one) ==> one.0@ == row_id
    }
}

pub open spec fn wanted_needs<F>(
    after: Option<u64>, wants: spec_fn(Seq<u8>) -> bool, has: spec_fn(F, Seq<u8>, u64, i64) -> bool,
    holds: spec_fn(Seq<u8>) -> bool, file: F,
) -> bool {
    exists|id: Seq<u8>, at: u64, until: i64| {
        &&& #[trigger] has(file, id, at, until)
        &&& holds(id)
        &&& wants(id)
        &&& after matches Some(after) ==> after < at
    }
}

}

/// Whether a file or an archived run whose last commit is `last` may hold a version of the commit `written` or of a later
/// one. One that ends before it is not opened for such a version.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    !out ==> forall|at: u64| written <= at ==> !#[trigger] at_or_before(at, last),
    out ==> at_or_before(written, last),
))]
pub fn reaches(last: u64, written: u64) -> bool { last >= written }

/// Whether `file` may hold a version current past `floor` (and of `id`, if given).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|f: i64| #[trigger] stands_past.requires((file, f)),
        forall|one: &Iid| #[trigger] has_room_for.requires((file, one)),
    ensures
        !out ==> forall|has: spec_fn(F, Seq<u8>, u64, i64) -> bool|
            (forall|f: i64, ok: bool| #[trigger] stands_past.ensures((file, f), ok)
                ==> (!ok ==> forall|row_id: Seq<u8>, at: u64, until: i64| #[trigger] has(file, row_id, at, until) ==> until <= f))
            && (forall|one: &Iid, ok: bool| #[trigger] has_room_for.ensures((file, one), ok)
                ==> (!ok ==> forall|other: Seq<u8>, at: u64, until: i64| #[trigger] has(file, other, at, until) ==> other != one.0@))
            ==> !current_needs(floor, id, has, file),
))]
pub fn current_may_need<F: Copy, SP: Fn(F, i64) -> bool, HR: Fn(F, &Iid) -> bool>(
    floor: Option<i64>, id: Option<Iid>, file: F, stands_past: SP, has_room_for: HR,
) -> bool {
    if let Some(floor) = floor {
        if !stands_past(file, floor) { return false; }
    }
    if let Some(id) = &id {
        if !has_room_for(file, id) { return false; }
    }
    true
}

/// Whether `file` may hold a wanted version written after `after`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|id: &Iid| #[trigger] may_hold.requires((id,)),
        forall|lower: &Iid, upper: &Iid| #[trigger] may_want.requires((lower, upper)),
    ensures
        !out ==> forall|has: spec_fn(F, Seq<u8>, u64, i64) -> bool, holds: spec_fn(Seq<u8>) -> bool, wants: spec_fn(Seq<u8>) -> bool|
            (last_commit matches Some(last) ==> forall|id: Seq<u8>, at: u64, until: i64| #[trigger] has(file, id, at, until) ==> at <= last)
            && #[trigger] holds_bounds(partition, recorded, may_hold, holds)
            && #[trigger] selects(may_want, wants)
            && (points matches Some(few) ==> forall|id: Seq<u8>| #[trigger] wants(id)
                ==> exists|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id)
            ==> !#[trigger] wanted_needs(after, wants, has, holds, file),
))]
#[allow(unused_variables)]
pub fn wanted_may_need<F, M: Fn(&Iid) -> bool, W: Fn(&Iid, &Iid) -> bool>(
    file: F, after: Option<u64>, last_commit: Option<u64>,
    partition: Option<(Iid, Iid)>, recorded: Option<(Iid, Iid)>,
    may_hold: M, may_want: W, points: Option<&[Iid]>,
) -> bool {
    if let Some(after) = after {
        if let Some(last) = last_commit {
            if last <= after { return false; }
        }
    }
    !leaves_out(partition, recorded, may_hold, may_want, points)
}

/// The files that a read opens, in their order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|file: F| #[trigger] may_need.requires((file,)),
    ensures
        forall|needs: spec_fn(F) -> bool|
            (forall|file: F, ok: bool| #[trigger] may_need.ensures((file,), ok) ==> (!ok ==> !needs(file)))
            ==> #[trigger] kept_of(files@, out@, needs),
))]
pub fn kept<F: Copy, P: Fn(F) -> bool>(files: Vec<F>, may_need: P) -> Vec<F> {
    let mut out: Vec<F> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= files@.len(),
            forall|file: F| #[trigger] may_need.requires((file,)),
            forall|i: int| 0 <= i < at && !out@.contains(#[trigger] files@[i]) ==> may_need.ensures((files@[i],), false),
            forall|i: int| 0 <= i < out@.len() ==> files@.contains(#[trigger] out@[i]),
        decreases files@.len() - at,
    ))]
    while at < files.len() {
        let file = files[at];
        if may_need(file) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost before = out@; }
            out.push(file);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(out@[before.len() as int] == files@[at as int]);
                assert forall|i: int| 0 <= i <= at && !out@.contains(#[trigger] files@[i])
                    implies may_need.ensures((files@[i],), false) by {
                    if i < at && before.contains(files@[i]) {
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
    use super::kept;

    #[test]
    fn the_needed_files_keep_their_order() {
        assert_eq!(kept(vec![4, 1, 9, 1, 3], |file: u8| file < 4), [1, 1, 3]);
        assert!(kept(Vec::<u8>::new(), |file: u8| file < 4).is_empty());
        assert!(kept(vec![4], |file: u8| file < 0).is_empty());
    }
}
