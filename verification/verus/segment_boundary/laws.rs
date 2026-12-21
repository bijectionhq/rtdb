use crate::boundary::{select, BoundaryError};
use vstd::prelude::*;

verus! {

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary<K: Copy>(flushed: Option<i64>, latest: Option<(i64, K)>, recorded: Option<u64>) {
    let cut = select(flushed, latest);
    proof {
        match latest {
            None => assert(cut matches Ok(c) && c.frozen() == None),
            Some((p, k)) => {
                if flushed == None || (flushed is Some && flushed->Some_0 < p) {
                    if p < 0 {
                        assert(cut == Err(BoundaryError::BeforeLog));
                    } else {
                        assert(cut matches Ok(c) && c.frozen() == Some((p as u64, k)));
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
        assert(recovered matches Ok(Some(key)) ==> latest matches Some((_, original)) && key == original);
        assert(recovered == Ok(None) <==> (recorded == None && written == None));
    }
}


// Compare the values produced by two independent reads of the same
// transaction positions. The journal alone cannot authenticate the key.
pub fn transfer<K: Copy>(position: i64, flushed: Option<i64>, written_key: K, local_key: K)
    requires position >= 0, flushed == None || (flushed is Some && flushed->Some_0 < position),
{
    let writer = select(flushed, Some((position, written_key)));
    let reader = select(flushed, Some((position, local_key)));
    assert(writer is Ok && reader is Ok);
    if let (Ok(a), Ok(b)) = (writer, reader) {
        let version = a.through_tx();
        let recovered = b.replay(version);
        assert(version == Some(position as u64));
        assert(recovered == Ok(Some(local_key)));
        assert((recovered == Ok(Some(written_key))) == (local_key == written_key));
    }
}

}
