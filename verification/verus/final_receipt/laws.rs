//! No database of a family publishes a root over a file with a row of an erase once the receipt of that erase is out.
//!
//! The receipt waits for one finished review of each database (`EraseProgress::ImagesRetired`, asked by `member_log::settled`). So the
//! law is about one database and one erase. [`World`] holds its files, and a review that passed leaves no file with such a row that a
//! root can still name ([`a_review_that_passes_leaves_no_row`]). Each later step keeps that, whether the receipt is published, a root is
//! registered, or an audit runs. So a root that is owed after the receipt is out names clean files, and the receipt need not know it.
//!
//! The review decides by the steps of production: [`Retained::of`] over the kept roots, [`proves`] over each claim, and
//! [`NoOlderUploads::of`] over what is left.
//!
//! A job that was planned before the erase can store its file after the review. [`erase_standing`] refuses its publication, so no
//! root names the file ([`a_file_planned_before_the_erase_is_in_no_root`]). A job over other files than a table's is refused in the
//! same way by the marks of the ledgers (`admit_publication`), which the writer reads before the append.
//!
//! Two kinds of database have no review here, and need none. One whose disposal settled has no file left, and nothing is born or
//! written under its id again. One that ended without a root has nobody who could register one, so its files stay unread until its
//! disposal takes them.
//!
//! Read and not proved:
//! - A claim comes before its file, and it names the version that the content was taken from (shell `shared-reach`).
//! - Content taken at or past `resolved` was taken without the rows of the erase, because the history of the database has the erase by
//!   then (`RTDB.Erase.Images.Writes`).
//! - A writer cuts from the newest published root on. One that lost its epoch publishes no root, so no root can name what it stores later.
//! - A passed audit found no row of the erase in the roots that it judged, nor in those that reflect the erase.

use crate::publish_step::{EraseStanding, erase_standing};
use crate::retained::{Retained, Root};
use crate::roots::NoOlderUploads;
use crate::upload_claim::{Holder, named, proves};
use vstd::prelude::*;

verus! {

pub ghost struct World {
    /// The version from which the history of the database has the erase.
    pub resolved: nat,
    /// The version of the newest published root. A writer cuts at or past it.
    pub floor: nat,
    /// The file is stored, no root names it, and one still can.
    pub open: spec_fn(nat) -> bool,
    /// A pending, owed or published root names the file.
    pub rooted: spec_fn(nat) -> bool,
    /// The file has a row that the erase takes.
    pub dirty: spec_fn(nat) -> bool,
    /// A review of the database passed.
    pub reviewed: bool,
}

pub open spec fn put(all: spec_fn(nat) -> bool, n: nat, one: bool) -> spec_fn(nat) -> bool {
    |m: nat| if m == n { one } else { all(m) }
}

/// No root names a row of the erase, and none can come to do so by a file that stands.
pub open spec fn clean(w: World) -> bool {
    forall|n: nat| #[trigger] (w.dirty)(n) ==> !(w.open)(n) && !(w.rooted)(n)
}

pub open spec fn sound(w: World) -> bool { w.reviewed ==> clean(w) && w.resolved <= w.floor }

pub open spec fn stored(w: World, n: nat, dirty: bool) -> World {
    World { open: put(w.open, n, true), dirty: put(w.dirty, n, dirty), ..w }
}

/// A root is registered over the file `n`. The root may be one that is owed.
pub open spec fn registered(w: World, n: nat) -> World {
    World { open: put(w.open, n, false), rooted: put(w.rooted, n, true), ..w }
}

/// The files that `claims` stand for are the open ones. `file` gives the file of each claim.
pub open spec fn told(w: World, claims: Seq<Holder>, file: spec_fn(int) -> nat, erase: u64, audit_failed: bool) -> bool {
    &&& forall|n: nat| #[trigger] (w.open)(n) && (w.dirty)(n) ==> exists|i: int| 0 <= i < claims.len() && #[trigger] file(i) == n
    &&& forall|i: int| 0 <= i < claims.len() && (#[trigger] (w.dirty)(file(i))) ==> match claims[i] {
        // A later job of the same issuer writes its patches over those of this erase, once an audit of it passed.
        Holder::Job { same, position } => !same || position <= erase || audit_failed,
        claim => named(claim) matches Some(version) ==> version < w.resolved,
    }
}

/// **A review that passes leaves no file with a row of the erase that a root names or can name.** `roots` are those that the
/// database keeps, `judged` says of each pending and each owed one whether an audit judged it.
fn a_review_that_passes_leaves_no_row(
    Ghost(w): Ghost<World>, roots: &[Root], claims: &[Holder], Ghost(file): Ghost<spec_fn(int) -> nat>, judged: &[bool],
    writing: bool, erase: u64, audit_failed: bool,
) -> (passed: Option<NoOlderUploads>)
    requires
        told(w, claims@, file, erase, audit_failed),
        // Each kept root that reflects the erase does so from the version on that has it, and the newest one is among them.
        roots@.len() > 0,
        forall|i: int| 0 <= i < roots@.len() ==> ((#[trigger] roots@[i]).clean_from matches Some(from) ==> w.resolved <= from && w.resolved <= w.floor),
        // What an audit that passed says of the files under the roots that it judged.
        (forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i]) ==> forall|n: nat| #[trigger] (w.dirty)(n) ==> !(w.rooted)(n),
    ensures passed is Some ==> sound(World { reviewed: true, ..w }),
{
    let Some(kept) = Retained::of(roots) else { return None };
    proof { assert(roots@[0].clean_from is Some); }
    let mut open = false;
    let mut read: usize = 0;
    while read < claims.len()
        invariant
            read <= claims@.len(),
            told(w, claims@, file, erase, audit_failed),
            w.resolved <= kept.reflection(),
            !open ==> forall|i: int| 0 <= i < read ==> !(#[trigger] (w.dirty)(file(i))),
        decreases claims@.len() - read,
    {
        if !proves(claims[read], kept.reflected_at(), erase, audit_failed) { open = true; }
        read += 1;
    }
    let passed = NoOlderUploads::of(writing, judged, open);
    proof {
        if passed is Some {
            assert forall|n: nat| #[trigger] (w.dirty)(n) implies !(w.open)(n) && !(w.rooted)(n) by {
                if (w.open)(n) {
                    let i = choose|i: int| 0 <= i < claims@.len() && #[trigger] file(i) == n;
                    assert(!(w.dirty)(file(i)));
                }
            }
        }
    }
    passed
}

/// A writer stores a file that it cut from the log at `version`.
proof fn a_file_from_the_log_keeps_it(w: World, n: nat, version: nat, dirty: bool)
    requires
        sound(w),
        w.floor <= version,
        w.resolved <= version ==> !dirty,
    ensures sound(stored(w, n, dirty)),
{
}

/// A compaction stores a file from files that a root names. It has a row only if one of them does.
proof fn a_file_from_other_files_keeps_it(w: World, n: nat, dirty: bool)
    requires
        sound(w),
        dirty ==> exists|m: nat| #[trigger] (w.rooted)(m) && (w.dirty)(m),
    ensures sound(stored(w, n, dirty)),
{
}

/// A job was `planned` at a version of the database and stores its file at any later time, also after the review. The answer is
/// whether a root can come to name the file. `erase` is the latest one of the table, `witness` the one that the job masked.
fn a_file_planned_before_the_erase_is_in_no_root(
    Ghost(w): Ghost<World>, Ghost(n): Ghost<nat>, Ghost(dirty): Ghost<bool>,
    planned: u64, erase: u64, at: u64, witness: Option<u64>, admitted: &[u64],
) -> (open: bool)
    requires
        sound(w),
        !(w.rooted)(n),
        w.resolved <= erase,
        // The job read its input at `planned` and masked the erases through `witness`.
        dirty ==> planned < w.resolved && (witness matches Some(covered) ==> covered < w.resolved),
    ensures sound(World { open: put(w.open, n, open), dirty: put(w.dirty, n, dirty), ..w }),
{
    match erase_standing(planned, erase, at, witness, admitted) {
        EraseStanding::FollowsPlan => false,
        _ => true,
    }
}

/// **After the review a root names no row of the erase, also one that is owed after the receipt is out.**
proof fn a_root_after_the_review_is_clean(w: World, n: nat)
    requires
        sound(w),
        (w.open)(n),
    ensures
        sound(registered(w, n)),
        w.reviewed ==> !(w.dirty)(n),
{
}

/// A published root raises the version from which the next cut is taken, and an audit takes rows away.
proof fn a_published_root_and_an_audit_keep_it(w: World, version: nat, left: spec_fn(nat) -> bool)
    requires
        sound(w),
        w.floor <= version,
        forall|n: nat| #[trigger] left(n) ==> (w.dirty)(n),
    ensures
        sound(World { floor: version, ..w }),
        sound(World { dirty: left, ..w }),
{
}

/// The review is needed: before it a file with a row can stand open, and the next root names it.
proof fn an_open_upload_can_be_rooted_without_a_review(w: World, n: nat)
    requires
        !w.reviewed,
        (w.open)(n),
        (w.dirty)(n),
    ensures
        sound(w),
        (registered(w, n).rooted)(n) && (registered(w, n).dirty)(n),
{
}

}
