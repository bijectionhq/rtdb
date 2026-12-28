
use vstd::prelude::*;

verus! {

// Decode an anchor for which no bytes were cached, then compare that
// byte identity on another warm read. No precondition or postcondition
// is assumed for the second decoder, so the read cannot depend on it.
fn anchor_readback_is_stable<D>(
    applied: u64, position: u64, held_epoch: u64, read_epoch: u64, record: bool, sections: bool,
    observed: [u8; 32], later: [u8; 32], unavailable: D,
)
    where D: Fn() -> Result<(u64, bool, bool), u8>,
{
    let fail = || -> (out: Result<(u64, bool, bool), u8>) ensures out == Err(1), { Err(1) };
    let failed = crate::anchor::readback(applied, applied, held_epoch, None, observed, fail);
    assert(failed == Err(1));
    let decoded: Result<(u64, bool, bool), u8> = Ok((read_epoch, record, sections));
    let compare = || -> (out: Result<(u64, bool, bool), u8>)
        ensures out == decoded,
    { decoded };
    let checked = crate::anchor::readback(applied, applied, held_epoch, None, observed, compare);
    assert((checked == Ok(Some(observed))) <==> (held_epoch == read_epoch && record && sections));
    let Ok(Some(digest)) = checked else {
        assert(checked == Ok(None));
        return;
    };
    assert(digest == observed);
    let again = crate::anchor::readback(applied, position, held_epoch, Some(digest), later, unavailable);
    assert(again == if applied == position && observed@ == later@ { Ok(Some(later)) } else { Ok(None) });
}

}
