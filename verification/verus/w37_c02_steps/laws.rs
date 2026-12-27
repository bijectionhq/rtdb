//! Composition laws for the decisions of the simulated disk, uploads, footprints and journal windows.

use crate::{checkpoint_w37_step, sim_fs_step, upload_step};
use vstd::prelude::*;

verus! {

/// A torn append is a strict prefix: what a crash leaves is at least the durable part and never all of a pending append.
proof fn a_torn_append_is_a_strict_prefix(most: int, len: int, synced: int)
    requires 0 <= most, 0 <= synced < len,
    ensures
        synced <= synced + sim_fs_step::torn(most, len, synced) < len,
        sim_fs_step::torn(most, len, synced) <= most,
{
}

/// A crash that may keep more never keeps less.
proof fn a_wider_tear_keeps_no_less(one: int, other: int, len: int, synced: int)
    requires 0 <= one <= other,
    ensures sim_fs_step::torn(one, len, synced) <= sim_fs_step::torn(other, len, synced),
{
}

/// An armed interrupt fires once: the rename after the interrupted one succeeds, and so does every later one.
proof fn an_interrupt_fires_once(left: Option<usize>)
    requires sim_fs_step::counted(left).1,
    ensures
        left == Some(0usize),
        sim_fs_step::counted(sim_fs_step::counted(left).0) == (None::<usize>, false),
{
}

/// A sync that failed with pending bytes gave them up: no later sync of the same file makes them durable.
proof fn given_up_bytes_never_become_durable(len: usize, synced: usize)
    requires synced < len,
    ensures !sim_fs_step::durable(len, synced),
{
}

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

/// After an attempt whose end is unknown a window discloses nothing, and after a selection only what it selected.
proof fn a_window_discloses_only_what_it_knows(prior: int, next: int)
    ensures
        checkpoint_w37_step::expected(checkpoint_w37_step::Selection::Attempted, prior) is None,
        checkpoint_w37_step::expected(checkpoint_w37_step::Selection::Selected(next), prior) == Some(next),
{
}

/// A journal that stands still never passes for one that took the image.
proof fn a_standing_journal_has_not_landed(seen: checkpoint_w37_step::Landed, held: u64, next: u64)
    requires next == held + 1, seen.generation == held,
    ensures !checkpoint_w37_step::landed(seen, next),
{
}

}
