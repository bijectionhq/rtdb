//! Which installation a journal belongs to, and how the position of an unanswered write stands after a reopening.
//!
//! `verification/verus/w32_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a journal is registered as. Each of them derives its installations in a domain of its own.
#[derive(Clone, Copy)]
pub(super) enum Registration {
    Family,
    Installation,
    Attachment,
}

/// How an expected write stands in the generation that was recovered.
pub(super) enum Standing {
    /// The evidence for an exact retry is gone.
    Retired,
    Held,
    Excluded,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn domain_of(registration: Registration) -> int {
    match registration {
        Registration::Family => 2,
        Registration::Installation => 3,
        Registration::Attachment => 4,
    }
}

/// How a checkpoint through `at` stands beside a root through `through`, whose image is the expected one if `same_image`.
pub(super) open spec fn checkpoint_stands(at: u64, through: u64, same_image: bool) -> Standing {
    if at > through {
        Standing::Excluded
    } else if at == through && same_image {
        Standing::Held
    } else {
        Standing::Retired
    }
}

}

/// The byte that keeps the installations of one registration apart from those of every other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == domain_of(registration)))]
pub(super) fn domain(registration: Registration) -> u8 {
    match registration {
        Registration::Family => 2,
        Registration::Installation => 3,
        Registration::Attachment => 4,
    }
}

/// Whether a journal keeps competing caches of its installation out by a lock file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> registration is Family,
))]
pub(super) fn excludes_caches(registration: Registration) -> bool {
    match registration {
        Registration::Installation | Registration::Attachment => true,
        Registration::Family => false,
    }
}

/// Whether an image fits into one object of the local log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> bytes > limit))]
pub(super) fn image_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

/// Whether an expectation names this store: the same installation, and the same incarnation of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!installation || !incarnation)))]
pub(super) fn names_store(installation: bool, incarnation: bool) -> bool {
    installation && incarnation
}

/// Whether a checkpoint through `through` already covers the decision at `at`, and with it the receipt of the decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> at > through))]
pub(super) fn is_covered(at: u64, through: u64) -> bool {
    at <= through
}

/// How a decision stands whose receipt was looked for in the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Held <==> found,
    out is Excluded <==> !found,
))]
pub(super) fn decision_standing(found: bool) -> Standing {
    if found { Standing::Held } else { Standing::Excluded }
}

/// Whether the image of the root says anything about a checkpoint through `at`. Another checkpoint may cover the same prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (at < through || at > through)))]
pub(super) fn compares_image(at: u64, through: u64) -> bool {
    at == through
}

/// How a checkpoint through `at` stands beside the root through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == checkpoint_stands(at, through, same_image)))]
pub(super) fn checkpoint_standing(at: u64, through: u64, same_image: bool) -> Standing {
    if at > through {
        Standing::Excluded
    } else if at == through && same_image {
        Standing::Held
    } else {
        Standing::Retired
    }
}

/// Whether the decision at `next` is the one right after `previous`. Nothing follows the last ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next == previous + 1))]
pub(super) fn follows(previous: u64, next: u64) -> bool {
    previous < u64::MAX && next == previous + 1
}

/// Leave one byte for the tag and keep the chunk size positive even for a degenerate limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    limit > 1 ==> out + 1 == limit,
    limit <= 1 ==> out == 1,
))]
pub(super) fn chunk_room(limit: usize) -> usize {
    if limit > 1 { limit - 1 } else { 1 }
}

/// The empty decision still needs a whole record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    chunks == 0 ==> out == 1,
    chunks > 0 ==> out == chunks,
))]
pub(super) fn record_count(chunks: usize) -> usize {
    if chunks == 0 { 1 } else { chunks }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> index == 0 && count == 1,
    out == 1 <==> index == 0 && count != 1,
    out == 2 <==> index != 0 && index + 1 != count,
    out == 3 <==> index != 0 && index + 1 == count,
))]
pub(super) fn record_tag(index: usize, count: usize) -> u8 {
    match (index == 0, count > 0 && index == count - 1) {
        (true, true) => 0,
        (true, false) => 1,
        (false, false) => 2,
        (false, true) => 3,
    }
}

/// A continuation carries the buffer it extends.
/// A fresh start discards any incomplete decision left by a crash.
pub(super) enum Fragment<T> {
    Whole,
    First,
    Middle(T),
    Last(T),
    Orphan,
    Unknown(Option<T>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Whole <==> tag == 0,
    out is First <==> tag == 1,
    out is Middle <==> tag == 2 && begun is Some,
    out is Last <==> tag == 3 && begun is Some,
    out matches Fragment::Middle(buffer) ==> begun == Some(buffer),
    out matches Fragment::Last(buffer) ==> begun == Some(buffer),
    out is Orphan <==> (tag == 2 || tag == 3) && begun is None,
    tag > 3 ==> out == Fragment::Unknown(begun),
))]
pub(super) fn fragment<T>(tag: u8, begun: Option<T>) -> Fragment<T> {
    match (tag, begun) {
        (0, _) => Fragment::Whole,
        (1, _) => Fragment::First,
        (2, Some(buffer)) => Fragment::Middle(buffer),
        (3, Some(buffer)) => Fragment::Last(buffer),
        (2 | 3, None) => Fragment::Orphan,
        (_, prior) => Fragment::Unknown(prior),
    }
}

/// Both the root image and each carried decision must fit before the next field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> length <= bytes@.len(),
    out matches Some((front, rest)) ==> front@.len() == length && bytes@ == front@ + rest@,
))]
pub(super) fn root_prefix(bytes: &[u8], length: usize) -> Option<(&[u8], &[u8])> {
    if length > bytes.len() { return None; }
    let (front, rest) = bytes.split_at(length);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= front@ + rest@); }
    Some((front, rest))
}

/// Only positions strictly after the root have a slot, starting at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> at <= through,
    out matches Some(slot) ==> through + 1 + slot == at,
))]
pub(super) fn digest_slot(through: u64, at: u64) -> Option<u64> {
    if at > through { Some(at - through - 1) } else { None }
}

pub(super) enum Append {
    Covered,
    Conflict,
    Retry,
    Gap,
    Write,
}

/// A held position can only be retried with the same digest.
/// Compare relative positions so the check never adds to the largest ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Covered <==> at <= through,
    out is Conflict <==> at > through && same == Some(false),
    out is Retry <==> at > through && same == Some(true),
    out is Gap <==> at > through && same is None && at != through + held + 1,
    out is Write <==> at > through && same is None && at == through + held + 1,
))]
pub(super) fn append_action(through: u64, held: u64, at: u64, same: Option<bool>) -> Append {
    if is_covered(at, through) { return Append::Covered; }
    match same {
        Some(true) => Append::Retry,
        Some(false) => Append::Conflict,
        None => if follows(held, at - through) { Append::Write } else { Append::Gap },
    }
}

/// A journal position and a log version each advance by one or have no successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> previous == u64::MAX,
    out matches Some(next) ==> next == previous + 1,
))]
pub(super) fn successor(previous: u64) -> Option<u64> {
    if previous == u64::MAX { None } else { Some(previous + 1) }
}

pub(super) enum Checkpoint {
    Outside,
    CarrySuffix,
    AtEnd,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Outside <==> at < through || at > end,
    out is CarrySuffix <==> through <= at && at < end,
    out is AtEnd <==> through <= at && at == end,
))]
pub(super) fn checkpoint_action(through: u64, end: u64, at: u64) -> Checkpoint {
    if at < through || at > end {
        Checkpoint::Outside
    } else if at < end {
        Checkpoint::CarrySuffix
    } else {
        Checkpoint::AtEnd
    }
}

/// A failed replacement can leave the old root installed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    installed <= previous ==> out == 0,
    installed > previous ==> previous + out == installed,
))]
pub(super) fn newly_covered(previous: u64, installed: u64) -> u64 {
    installed.saturating_sub(previous)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= covered && out <= held,
    out == covered || out == held,
))]
pub(super) fn retired_digests(covered: usize, held: usize) -> usize {
    if covered < held { covered } else { held }
}
