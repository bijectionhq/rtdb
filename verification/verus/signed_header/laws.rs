// What the readers of a signed header rely on: the unit that its address names, what an unread extension says, and whose
// history a newborn database continues.

use crate::{birth::*, commitment::named, coord::{DatabaseId, Version}, coordinates::*, header::*, statement::BirthTerms, Lsn};
use vstd::prelude::*;

verus! {

// LAW: two frames of one database share an address only where they are the same frame of the same stream at the same version.
// So the key that is punctured with one frame opens no other one.
fn an_address_names_one_frame(one: FrameCoordinates, at: Lsn, other: FrameCoordinates, there: Lsn)
{
    if let (Ok(first), Ok(second)) = (one.address(at), other.address(there)) {
        proof { streams_have_their_numbers(one.stream, other.stream); }
        assert(numbers_apart(one.stream, first.stream, other.stream, second.stream));
        assert(first == second ==> one_stream(one.stream, other.stream) && one.ordinal == other.ordinal
            && at.0 + one.offset == there.0 + other.offset);
        assert(first == second && one.offset == other.offset ==> at == there);
    }
}

// LAW: a version that a frame was given leads back to that frame.
fn a_version_leads_back(line: FrameCoordinates, at: Lsn)
{
    if let Ok(version) = line.version(at) {
        let back = line.own_lsn(version);
        assert(back is Ok && back->Ok_0 == at);
        let held = line.check_aligned(at, version);
        assert(held is Ok);
    }
}

// LAW: the line that a cut fixes holds that cut, and one-stream replay takes it.
fn a_cut_lies_on_the_line_it_fixes(at: Lsn, version: Version)
{
    if let Ok(line) = FrameCoordinates::aligned_at(at, version) {
        let held = line.check_aligned(at, version);
        let taken = line.require_aligned();
        assert(held is Ok && taken is Ok);
    }
}

// LAW: a header that needs an interpreter tells nobody else that a frame has no time, no restore and no place. It refuses.
fn an_unread_extension_is_refused(header: &FrameHeader, at: Lsn)
{
    if header.requires_extension() {
        let (coordinates, address) = (header.coordinates(), header.address(at));
        let (time, restore) = (header.system_time(), header.restore_digest());
        assert(coordinates is Err && address is Err && time is Err && restore is Err);
        let (decision, birth, witness) = (header.decision_digest(), header.birth(), header.idle_witness());
        assert(named(header.evidence()) is None);
        assert(decision is None && birth is None && witness is None);
    }
}

// LAW: the lower bound of an idle Beacon is never read as the time of a commit, and no header names a restore and a decision.
fn a_header_says_one_thing(header: &FrameHeader)
{
    let (time, witness) = (header.system_time(), header.idle_witness());
    assert(time matches Ok(Some(_)) ==> witness is None);
    let (restore, decision) = (header.restore_digest(), header.decision_digest());
    assert(restore matches Ok(Some(_)) ==> decision is None);
}

// LAW: no fork continues its own history, neither by the database that was lost nor by the one that its cut names.
fn a_child_is_not_its_own_parent(child: DatabaseId, origin: ForkOrigin, terms: BirthTerms)
{
    if let Ok(fork) = ForkedBirth::new(child, origin, terms) {
        let (named, from) = (fork.child(), fork.origin());
        proof {
            fork.bears_one(named, child);
            fork.comes_from_one(from, origin);
        }
        assert(named == child && from == origin && !from.continues(named));
    }
}

// LAW: the root of an import is read back as it was signed, and its first frame opens it on the line of the surviving cut alone.
// The cut must fit a signed offset. The version after that cut is the first of the newborn.
fn an_import_goes_on_after_the_surviving_cut(
    child: DatabaseId, lost: DatabaseId, point: ForkPoint, root: [u8; 32], terms: BirthTerms,
    at: Lsn, candidate: FrameCoordinates,
)
{
    if let Ok(fork) = ForkedBirth::imported(child, lost, point, root, terms) {
        let kept = fork.imported_root();
        assert(kept matches Some(own) && own@ == root@);
        let offered = fork.open_import(at.0, candidate.place());
        assert((offered is Some) == (at.0 == 1 && candidate.one_line()
            && candidate.offset as int == point.cut.basis.version.0 as int));
        let line = FrameCoordinates::aligned_at(Lsn(0), point.cut.basis.version);
        if let Ok(line) = line {
            let opened = fork.open_import(1, line.place());
            assert(opened is Some);
            if let Some(cut) = opened {
                let agrees = cut.agrees(root, child.0, lost.0, point.cut.basis.version.0, point.cut.system_time.0);
                let reversed = cut.agrees(root, lost.0, child.0, point.cut.basis.version.0, point.cut.system_time.0);
                assert(agrees && !reversed);
            }
            let first = line.version(Lsn(1));
            assert(first matches Ok(version) && version.0 == point.cut.basis.version.0 + 1);
        }
        assert((line is Ok) == (point.cut.basis.version.0 <= i64::MAX));
        let from = fork.origin();
        proof {
            fork.comes_from_one(from, ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) });
            if child.0@ == lost.0@ { assert(false); }
        }
        assert(!from.continues(child));
    }
}

}
