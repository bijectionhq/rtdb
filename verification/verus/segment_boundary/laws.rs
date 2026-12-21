use crate::boundary::{select, BoundaryError};
use crate::position::{TransactionKey, TxId};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary(flushed: Option<TransactionKey>, latest: Option<TransactionKey>, recorded: Option<u64>) {
    let cut = select(flushed, latest);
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
    let writer = select(flushed, Some(written_key));
    let reader = select(flushed, Some(local_key));
    assert(writer is Ok && reader is Ok);
    if let (Ok(a), Ok(b)) = (writer, reader) {
        let version = a.through_tx();
        let recovered = b.replay(version);
        assert(version == Some(position as u64));
        assert(recovered == Ok(Some(local_key)));
        assert((recovered == Ok(Some(written_key))) == (local_time == written_time));
    }
}

}
