use crate::boundary::{AdvanceError, BatchClock, stage};
use crate::coord::{Lsn, Version};
use crate::cut::{classify, opens, CutReplay, FrameSegment, Misplaced};
use crate::position::{TransactionKey, TxId};
use crate::refresh::{empty_at, AfterFailure, Refresh};
use crate::sections::FlushCut;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

// The writer and replay agree on the physical predecessor independently
// of the logical offset, installed root, and boundary payload.
pub fn opening_at_prefix(
    applied: Lsn, base: Lsn, through_tx: Option<Version>,
    position: Version, root: Option<Version>, before: bool,
) {
    let empty = empty_at(applied.0, base.0);
    let first = FrameSegment::First { boundary: Some(applied) };
    let cut = FlushCut::Boundary { end: applied, through_tx };
    let opened = first.replay(&cut, base, position, root, before);
    assert(empty == (opened is Ok));
    assert(empty == (applied.0 + 1 == base.0));
    assert(empty ==> 0 < base.0 && applied.0 < u64::MAX);
}

pub fn admission(serving: bool, recovering: bool) {
    let current = Refresh::Current.start(serving, recovering);
    let read = Refresh::Read.start(serving, recovering);
    let write = Refresh::Write.start(serving, recovering);
    assert((current == None) == recovering);
    assert(!recovering ==> current == Some(Refresh::Current));
    assert(read == Some(Refresh::Read));
    assert(write == if serving { Some(Refresh::Write) } else { read });
}

// Inspect the whole refresh decision with the original request, error
// and seat. A possible expiry requires that the exact boundary the
// writer could append there would itself pass the reader's cut check.
pub fn failed_refresh<E, S: Copy>(
    request: Refresh, serving: bool, recovering: bool, error: E, fenced: bool,
    applied: Option<u64>, active: Option<(u64, S)>, position: Version,
) {
    let Some(purpose) = request.start(serving, recovering) else {
        assert(request is Current && recovering);
        return;
    };
    let result = purpose.failed(error, fenced, applied, active);
    assert((result is Stop) == (!fenced || applied is None));
    if !fenced || applied.is_none() {
        assert(result == AfterFailure::Stop(error));
        return;
    }
    let end = Lsn(applied.unwrap());
    let probe = match active {
        Some((base, seat)) => {
            let first = FrameSegment::First { boundary: Some(end) };
            let cut = FlushCut::Boundary { end, through_tx: None };
            let trial = first.replay(&cut, Lsn(base), position, None, false);
            if trial.is_ok() { Some(seat) } else { None }
        }
        None => None,
    };
    assert(result == match request {
        Refresh::Current => AfterFailure::Withdraw(Err(error)),
        Refresh::Write if serving && probe is Some => AfterFailure::Probe(probe->Some_0),
        _ => AfterFailure::Withdraw(Ok(())),
    });
    assert((result is Probe) == (
        request is Write && serving && (active matches Some((base, _)) && end.0 + 1 == base)
    ));
}

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary(clock: BatchClock, end: Lsn, recorded: Option<Version>) {
    let flushed = clock.flushed();
    let latest = clock.latest();
    let cut = clock.select();
    proof {
        match latest {
            None => assert(cut.frozen() == None),
            Some(key) => {
                if flushed == None || (flushed is Some && flushed->Some_0.tx_id.0 < key.tx_id.0) {
                    assert(key.tx_id.0 >= 0);
                    assert(cut.frozen() == Some(key));
                } else {
                    assert(cut.frozen() == None);
                }
            },
        }
    }
    let section = cut.section(end);
    let written = section.through_tx();
    assert(section == (FlushCut::Boundary { end, through_tx: written }));
    let recovered = cut.replay(recorded);
    assert((recovered is Some) == (recorded == written));
    assert(recovered matches Some(Some(key)) ==> latest == Some(key));
    assert(recovered matches Some(Some(key)) ==> key.tx_id.0 >= 0);
    assert(recovered matches Some(Some(key)) ==> recorded == Some(Version(key.tx_id.0 as u64)));
    assert(recovered == Some(None) <==> (recorded == None && written == None));
}

// Independently opened clocks can differ in their absorbed prefix and in
// local times. A matching version always recovers the reader's exact key.
pub fn transfer(writer: BatchClock, reader: BatchClock, end: Lsn) {
    let a = writer.select();
    let b = reader.select();
    let version = a.section(end).through_tx();
    let recovered = b.replay(version);
    assert((recovered == Some(a.frozen())) == (a.frozen() == b.frozen()));
    assert(recovered is Some ==> recovered == Some(b.frozen()));
    assert(a.frozen() matches Some(w) ==> (b.frozen() matches Some(r) ==>
        ((recovered is Some) == (w.tx_id == r.tx_id))));
}

// The complete predecessor must still agree after staging. An initial
// negative position has no log version even when the predecessor is empty.
pub fn staged(clock: BatchClock, predecessor: Option<TransactionKey>, key: TransactionKey) {
    let ordered = key.advances(predecessor);
    let actual = clock.latest();
    let prior = clock.flushed();
    let pending = stage(predecessor, key);
    assert((pending is Some) == ordered);
    if let Some(order) = pending {
        let next = clock.advance(order);
        assert((next == Err(AdvanceError::StalePredecessor)) == (actual != predecessor));
        assert((next == Err(AdvanceError::BeforeLog)) == (actual == predecessor && key.tx_id.0 < 0));
        assert((next is Ok) == (actual == predecessor && key.tx_id.0 >= 0));
        if let Ok((after, at)) = next {
            let committed = after.latest();
            let flushed = after.flushed();
            assert(flushed == prior);
            assert(committed == Some(key) && at.0 == key.tx_id.0);
            assert(actual matches Some(p) ==>
                p.tx_id.0 < key.tx_id.0 && p.system_time.0 <= key.system_time.0);
        }
    }
}

pub fn version_not_time(position: i64, written_time: Timestamp, local_time: Timestamp, end: Lsn)
    requires position >= 0,
{
    let written_key = TransactionKey { tx_id: TxId(position), system_time: written_time };
    let local_key = TransactionKey { tx_id: TxId(position), system_time: local_time };
    let start = crate::boundary::opened(None);
    let (writer, at) = start.advance(stage(None, written_key).unwrap()).ok().unwrap();
    let (reader, here) = start.advance(stage(None, local_key).unwrap()).ok().unwrap();
    assert(at == here && at.0 == position);
    let version = writer.select().section(end).through_tx();
    let recovered = reader.select().replay(version);
    assert(version == Some(at));
    assert(recovered == Some(Some(local_key)));
    assert((recovered == Some(Some(written_key))) == (local_time == written_time));
}

// Absorbing the earlier cut commutes with the later application. The
// outstanding receipt survives until its own cut, even at equal times.
pub fn pending_cut(flushed: Option<TransactionKey>, first: TransactionKey, last: TransactionKey, end: Lsn)
    requires
        first.tx_id.0 >= 0,
        flushed matches Some(p) ==> p.tx_id.0 < first.tx_id.0 && p.system_time.0 <= first.system_time.0,
        first.tx_id.0 < last.tx_id.0,
        first.system_time.0 <= last.system_time.0,
{
    let start = crate::boundary::opened(flushed);
    let opened = start.select().replay(None);
    assert(opened == Some(None));
    let first_ok = first.advances(flushed);
    let last_ok = last.advances(Some(first));
    assert(first_ok && last_ok);
    let sealed = start.advance(stage(flushed, first).unwrap()).ok().unwrap().0;
    let one = sealed.select();
    let version = one.section(end).through_tx();
    assert(version == Some(Version(first.tx_id.0 as u64)));
    let original = one.replay(version);
    assert(original == Some(Some(first)));

    let grouped = sealed.advance(stage(Some(first), last).unwrap()).ok().unwrap().0;
    let delayed = grouped.absorb(first).unwrap();
    let early = sealed.absorb(first).unwrap();
    let empty = early.select().replay(None);
    assert(empty == Some(None));
    let resumed = early.advance(stage(Some(first), last).unwrap()).ok().unwrap().0;
    assert(delayed.marks() == resumed.marks());
    let duplicate = delayed.absorb(first);
    assert(duplicate == None);
    let recorded = grouped.select().section(end).through_tx();
    let replayed = delayed.select().replay(recorded);
    assert(recorded == Some(Version(last.tx_id.0 as u64)));
    assert(replayed == Some(Some(last)));
    let wrong = resumed.select().replay(version);
    assert(wrong == None);

    let complete = delayed.absorb(last).unwrap();
    let done = complete.select().replay(None);
    assert(done == Some(None));
}

// A seated opening demands the exact physical predecessor before consulting
// the database frontier. An unseated read still requires adjacency.
pub fn continuation(
    end: Lsn, at: Lsn, cut: FlushCut, frame: Version, root: Option<Version>, before: bool,
) {
    let first = FrameSegment::First { boundary: Some(end) };
    let required = first.required(at, false);
    let birth = first.required(at, true);
    assert(birth == None);
    assert(required == if at.0 == 1 { None } else { Some(end) });
    let missing = opens(end, None);
    assert(!missing);
    let names = opens(end, Some(cut));
    let seated = first.replay(&cut, at, frame, root, before);
    let unknown = FrameSegment::Unknown.replay(&cut, at, frame, root, before);
    let interior = FrameSegment::Interior.replay(&cut, at, frame, root, before);
    let initial = FrameSegment::First { boundary: None }.replay(&cut, at, frame, root, before);
    let decision = classify(&cut, frame, root, before);
    assert((names && (seated is Ok)) == (
        cut matches FlushCut::Boundary { end: named, .. } && named == end && at.0 == end.0 + 1
    ));
    assert(names && (seated is Ok) ==> seated == Ok(decision));
    match cut {
        FlushCut::Own { .. } => {
            assert(!names && seated == Err(Misplaced::OwnFirst) && initial == seated);
            assert(unknown == Ok(decision) && interior == unknown);
        }
        FlushCut::Boundary { end: named, .. } => {
            assert((unknown is Ok) == (at.0 == named.0 + 1));
            assert(unknown == seated);
            assert(interior is Err && initial is Err);
            assert(named.0 == u64::MAX ==> seated == Err(Misplaced::Exhausted));
        }
    }
}

// Adjacent logical positions can have any physical offset. In particular,
// a root at the end of a sealed segment does not settle an empty boundary.
pub fn opening(flushed: Option<TransactionKey>, end: Lsn, root: Version, frame: Version, key: TransactionKey)
    requires
        frame.0 == root.0 + 1,
        key.tx_id.0 >= 0,
        flushed matches Some(p) ==> p.tx_id.0 < key.tx_id.0 && p.system_time.0 <= key.system_time.0,
{
    let start = crate::boundary::opened(flushed);
    let empty = start.select();
    let empty_section = empty.section(end);
    let owed = classify(&empty_section, frame, Some(root), true);
    assert(owed == CutReplay::Pending);
    let empty_key = empty.replay(empty_section.through_tx());
    assert(empty_key == Some(None));

    let applied = start.advance(stage(flushed, key).unwrap()).ok().unwrap().0;
    let selected = applied.select();
    let section = selected.section(end);
    let from_root = classify(&section, frame, Some(root), true);
    let already = classify(&section, frame, Some(frame), false);
    let fresh = classify(&section, frame, Some(root), false);
    let no_root = classify(&section, frame, None, true);
    assert(from_root == CutReplay::Opening);
    assert(already == CutReplay::Covered);
    assert(fresh == CutReplay::Pending && no_root == CutReplay::Pending);
    let replayed = selected.replay(section.through_tx());
    assert(replayed == Some(Some(key)));
}
}
