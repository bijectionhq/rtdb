use vstd::prelude::*;

use crate::order_step::{
    archive_fault, cursor_fault, feed_fault, redemption_fault, ArchiveAsk, FeedAsk, SealBytes,
};

verus! {

/// A live feed must advance beyond its start, while an archive may answer an empty range.
pub(crate) fn equal_endpoints(at: u64) -> (out: (bool, bool))
    ensures out == (false, true),
{
    let live = feed_fault(FeedAsk { after: at, through: Some(at), within: false, event_formed: false });
    let sealed = archive_fault(ArchiveAsk {
        after: at, through: Some(at), of_owner: false, at_epoch: false, indexed: false, digest: None,
    });
    (live.is_none(), sealed.is_none())
}

/// A cursor within a commit names a formed event of a positive position.
pub(crate) fn resume_inside_commit(after: u64, formed: bool) -> (out: bool)
    ensures out == (after > 0 && formed),
{
    let fault = feed_fault(FeedAsk { after, through: None, within: true, event_formed: formed });
    fault.is_none()
}

/// An archive of one owner is read by no writer epoch, since it spans the epochs.
pub(crate) fn an_owner_archive_names_no_epoch(ask: ArchiveAsk)
    requires ask.of_owner, ask.at_epoch,
{
    let fault = archive_fault(ask);
    assert(fault is Some);
}

/// A registry digest is meaningful only on an indexed archive with no owner selection.
pub(crate) fn archive_digest(indexed: bool, owner: bool, bytes: usize) -> (out: bool)
    ensures out == (indexed && !owner && bytes == 32),
{
    let fault = archive_fault(ArchiveAsk {
        after: 0, through: None, of_owner: owner, at_epoch: false, indexed, digest: Some(bytes),
    });
    fault.is_none()
}

/// The contributors of a count are told only to a read that records its answers.
pub(crate) fn no_count_is_redeemed_unrecorded(queries: usize, exact: bool) {
    let out = redemption_fault(true, queries, exact, false);
    assert(out is Some);
}

/// A head beside a broken seal does not excuse the seal.
pub(crate) fn a_head_excuses_no_broken_seal(sent: SealBytes, whole: usize)
    requires sent.genesis == 0,
{
    let out = cursor_fault(true, Some(sent), whole);
    assert(out is Some);
}

/// A cursor without a head must supply a complete inline seal.
pub(crate) fn seal_only_cursor(sent: SealBytes, whole: usize) -> (out: bool)
    ensures out == (sent.genesis > 0 && sent.segment == 16 && sent.seal == whole),
{
    cursor_fault(false, Some(sent), whole).is_none()
}

}
