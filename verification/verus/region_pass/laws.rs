//! What a region calls covered can be imported there, and an operator hears of what can't.

use crate::pass_step::*;
use crate::loss_step::{accepts_evidence, covers_request, may_request, recheck_spec};
use vstd::prelude::*;

verus! {

proof fn a_settled_birth_needs_the_checked_root(bucket: bool, opened: bool, same_root: bool)
    requires accepts_evidence(bucket, true, opened, same_root),
    ensures bucket && opened && same_root,
{
}

proof fn fence_covers_the_admitted_interval(now: i64, requested: i64, recorded: i64, same_loss: bool)
    requires may_request(now, requested), covers_request(same_loss, requested, recorded),
    ensures same_loss && now < requested <= recorded && now < recorded,
{
}

proof fn two_rechecks_keep_the_same_cut(first_head: bool, first_manifest: bool, first_writer: bool, first_cell: bool,
    last_head: bool, last_manifest: bool, last_writer: bool, last_cell: bool,
    first: i64, middle: i64, last: i64)
    requires
        recheck_spec(first_head, first_manifest, first_writer, first_cell, first, middle) is Stable,
        recheck_spec(last_head, last_manifest, last_writer, last_cell, middle, last) is Stable,
    ensures
        first_head && first_manifest && first_writer && first_cell,
        last_head && last_manifest && last_writer && last_cell,
        first <= last,
{
}

/// **A database that no import brings back is told**, whichever way it came to that. Two passes in a row without an image
/// are one of them.
fn what_no_import_accepts_is_told(parked: Held) -> (out: Tell)
    requires parked is Nothing,
    ensures out is Incident,
{
    let kept = park_refreshed(parked);
    assert(kept is Uncovered);
    let first = tell(Image::Missing { again: false });
    assert(!(first is Nothing));
    tell(Image::Missing { again: true })
}

/// **An answer that is not known is no image.** It is never told as covered.
fn an_unknown_answer_is_not_covered() -> (out: Tell)
    ensures !(out is Nothing),
{
    tell(Image::Kept { accepted: None })
}

/// **A parked database is certified only by an image that an import accepts now.**
fn a_park_is_certified_by_an_image_that_serves(first: Held, later: Held) -> (certified: bool)
    ensures certified ==> first is Serves || later is Serves,
{
    match park_first(first) {
        Park::Keep => true,
        _ => matches!(park_refreshed(later), Park::Keep),
    }
}

/// **A bucket is registered only after both regions have its keys**, so no image is sealed under a key that one region lacks.
fn a_bucket_has_its_keys_first(registered: bool) -> (out: (Needs, Needs))
    ensures
        !registered ==> out.0 is Keys && out.1 is Registration,
        registered ==> out.0 is Nothing,
{
    (bucket_needs(registered, false), bucket_needs(registered, true))
}

/// **Keys that are still there a day after their expiry are told**, and none before its expiry.
fn keys_that_outlive_their_expiry_are_told(expires_at: i64, earliest: i64) -> (told: bool)
    ensures
        earliest >= expires_at + OVERDUE_AFTER ==> told,
        earliest < expires_at ==> !told,
{
    overdue(expires_at, earliest, OVERDUE_AFTER)
}

/// **An image is replaced before its keys end.** The image was sealed at the last moment of its bucket's width, and the image
/// that takes its place comes at most two passes later.
fn an_image_is_replaced_in_time(pass: u64, width: u64, window: u64) -> (admitted: bool)
    ensures admitted ==> width + 2 * pass < window,
{
    image_outlives(pass, width, window)
}

}
