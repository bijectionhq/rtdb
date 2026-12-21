use crate::boundary::{BatchClock, BoundaryError};
use crate::coord::{Lsn, Version};
use crate::cut::{classify, opens, CutReplay, FrameSegment, Misplaced};
use crate::position::{TransactionKey, TxId};
use crate::sections::FlushCut;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary(clock: BatchClock, end: Lsn, recorded: Option<Version>) {
    let flushed = clock.flushed();
    let latest = clock.latest();
    let cut = clock.select();
    proof {
        match latest {
            None => assert(cut matches Ok(c) && c.frozen() == None),
            Some(key) => {
                if flushed == None || (flushed is Some && flushed->Some_0.tx_id.0 < key.tx_id.0) {
                    if key.tx_id.0 < 0 {
                        assert(cut == Err(BoundaryError::BeforeLog));
                    } else {
                        assert(cut matches Ok(c) && c.frozen() == Some(key));
                    }
                } else {
                    assert(cut matches Ok(c) && c.frozen() == None);
                }
            },
        }
    }
    if let Ok(c) = cut {
        let section = c.section(end);
        let written = section.through_tx();
        assert(section == (FlushCut::Boundary { end, through_tx: written }));
        let recovered = c.replay(recorded);
        assert((recovered is Ok) == (recorded == written));
        assert(recovered matches Ok(Some(key)) ==> latest == Some(key));
        assert(recovered matches Ok(Some(key)) ==> key.tx_id.0 >= 0);
        assert(recovered matches Ok(Some(key)) ==> recorded == Some(Version(key.tx_id.0 as u64)));
        assert(recovered == Ok(None) <==> (recorded == None && written == None));
    }
}

// Compare independent reads at the same transaction position.
// A matching section alone cannot authenticate the local time.
pub fn transfer(position: i64, flushed: Option<TransactionKey>, written_time: Timestamp, local_time: Timestamp, end: Lsn)
    requires position >= 0, flushed == None || (flushed is Some && flushed->Some_0.tx_id.0 < position),
{
    let written_key = TransactionKey { tx_id: TxId(position), system_time: written_time };
    let local_key = TransactionKey { tx_id: TxId(position), system_time: local_time };
    let start = crate::boundary::opened(flushed);
    let writer = start.advance(flushed, written_key).unwrap().select();
    let reader = start.advance(flushed, local_key).unwrap().select();
    assert(writer is Ok && reader is Ok);
    if let (Ok(a), Ok(b)) = (writer, reader) {
        let version = a.section(end).through_tx();
        let recovered = b.replay(version);
        assert(version == Some(Version(position as u64)));
        assert(recovered == Ok(Some(local_key)));
        assert((recovered == Ok(Some(written_key))) == (local_time == written_time));
    }
}

// Staging may race another apply at the same predecessor. The exact
// completed key, not merely its position, must still match at application.
pub fn staged(clock: BatchClock, predecessor: Option<TransactionKey>, key: TransactionKey) {
    let ordered = key.advances(predecessor);
    let actual = clock.latest();
    let prior = clock.flushed();
    if ordered {
        let next = clock.advance(predecessor, key);
        assert((next is Some) == (actual == predecessor));
        if let Some(after) = next {
            let committed = after.latest();
            let flushed = after.flushed();
            assert(flushed == prior);
            assert(committed == Some(key));
            assert(actual matches Some(p) ==>
                p.tx_id.0 < key.tx_id.0 && p.system_time.0 <= key.system_time.0);
        }
    }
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
    let opened = start.select().ok().unwrap().replay(None);
    assert(opened == Ok(None));
    let first_ok = first.advances(flushed);
    let last_ok = last.advances(Some(first));
    assert(first_ok && last_ok);
    let sealed = start.advance(flushed, first).unwrap();
    let one = sealed.select().ok().unwrap();
    let version = one.section(end).through_tx();
    assert(version == Some(Version(first.tx_id.0 as u64)));
    let original = one.replay(version);
    assert(original == Ok(Some(first)));

    let grouped = sealed.advance(Some(first), last).unwrap();
    let delayed = grouped.absorb(first).unwrap();
    let early = sealed.absorb(first).unwrap();
    let empty = early.select().ok().unwrap().replay(None);
    assert(empty == Ok(None));
    let resumed = early.advance(Some(first), last).unwrap();
    assert(delayed.marks() == resumed.marks());
    let duplicate = delayed.absorb(first);
    assert(duplicate == None);
    let recorded = grouped.select().ok().unwrap().section(end).through_tx();
    let replayed = delayed.select().ok().unwrap().replay(recorded);
    assert(recorded == Some(Version(last.tx_id.0 as u64)));
    assert(replayed == Ok(Some(last)));
    let wrong = resumed.select().ok().unwrap().replay(version);
    assert(wrong == Err(BoundaryError::WrongVersion));

    let complete = delayed.absorb(last).unwrap();
    let done = complete.select().ok().unwrap().replay(None);
    assert(done == Ok(None));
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
    let empty = start.select().ok().unwrap();
    let empty_section = empty.section(end);
    let owed = classify(&empty_section, frame, Some(root), true);
    assert(owed == CutReplay::Pending);
    let empty_key = empty.replay(empty_section.through_tx());
    assert(empty_key == Ok(None));

    let applied = start.advance(flushed, key).unwrap();
    let selected = applied.select().ok().unwrap();
    let section = selected.section(end);
    let from_root = classify(&section, frame, Some(root), true);
    let already = classify(&section, frame, Some(frame), false);
    let fresh = classify(&section, frame, Some(root), false);
    let no_root = classify(&section, frame, None, true);
    assert(from_root == CutReplay::Opening);
    assert(already == CutReplay::Covered);
    assert(fresh == CutReplay::Pending && no_root == CutReplay::Pending);
    let replayed = selected.replay(section.through_tx());
    assert(replayed == Ok(Some(key)));
}
}
