use crate::boundary::{BatchClock, BoundaryError};
use crate::position::{TransactionKey, TxId};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary(clock: BatchClock, recorded: Option<u64>) {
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
        let written = c.through_tx();
        let recovered = c.replay(recorded);
        assert((recovered is Ok) == (recorded == written));
        assert(recovered matches Ok(Some(key)) ==> latest == Some(key));
        assert(recovered matches Ok(Some(key)) ==> key.tx_id.0 >= 0);
        assert(recovered matches Ok(Some(key)) ==> recorded == Some(key.tx_id.0 as u64));
        assert(recovered == Ok(None) <==> (recorded == None && written == None));
    }
}

// Compare independent reads at the same transaction position.
// A matching section alone cannot authenticate the local time.
pub fn transfer(position: i64, flushed: Option<TransactionKey>, written_time: Timestamp, local_time: Timestamp)
    requires position >= 0, flushed == None || (flushed is Some && flushed->Some_0.tx_id.0 < position),
{
    let written_key = TransactionKey { tx_id: TxId(position), system_time: written_time };
    let local_key = TransactionKey { tx_id: TxId(position), system_time: local_time };
    let start = crate::boundary::opened(flushed);
    let writer = start.advance(flushed, written_key).unwrap().select();
    let reader = start.advance(flushed, local_key).unwrap().select();
    assert(writer is Ok && reader is Ok);
    if let (Ok(a), Ok(b)) = (writer, reader) {
        let version = a.through_tx();
        let recovered = b.replay(version);
        assert(version == Some(position as u64));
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
pub fn pending_cut(flushed: Option<TransactionKey>, first: TransactionKey, last: TransactionKey)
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
    let version = one.through_tx();
    assert(version == Some(first.tx_id.0 as u64));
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
    let recorded = grouped.select().ok().unwrap().through_tx();
    let replayed = delayed.select().ok().unwrap().replay(recorded);
    assert(recorded == Some(last.tx_id.0 as u64));
    assert(replayed == Ok(Some(last)));
    let wrong = resumed.select().ok().unwrap().replay(version);
    assert(wrong == Err(BoundaryError::WrongVersion));

    let complete = delayed.absorb(last).unwrap();
    let done = complete.select().ok().unwrap().replay(None);
    assert(done == Ok(None));
}
}
