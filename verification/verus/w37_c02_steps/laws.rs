//! Composition laws for the decisions of uploads and journal windows.

use crate::upload_step;
use vstd::prelude::*;

verus! {

/// A cancellation without a fence settles nothing but the commit of this very upload.
proof fn an_unfenced_cancellation_settles_only_its_own_commit(present: bool, same: bool, own: bool)
    ensures
        upload_step::physically_settled(upload_step::cancelled(false, present, same, own))
            <==> upload_step::staged(present, same, own) is Owned,
{
}

/// A fence settles every upload, whatever the readback finds.
proof fn a_fence_settles_every_upload(answer: upload_step::ForkCancellation, present: bool, same: bool, own: bool)
    requires upload_step::fences(answer),
    ensures
        upload_step::physically_settled(upload_step::cancelled(upload_step::fences(answer), present, same, own)),
        upload_step::releases(answer),
{
}

/// A fence that comes later never takes back what a cancellation settled.
proof fn a_later_fence_keeps_the_settlement(fenced: bool, present: bool, same: bool, own: bool)
    requires upload_step::physically_settled(upload_step::cancelled(fenced, present, same, own)),
    ensures
        upload_step::cancelled(true, present, same, own) == upload_step::cancelled(fenced, present, same, own),
{
}

}
