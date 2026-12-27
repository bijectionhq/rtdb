//! What a family directory decides about its scope, its roster and the turns that it publishes.
//!
//! `verification/verus/w24_c02_steps` and `verification/verus/embedded_wal` mount this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the owner of a directory stands with its image.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Moment {
    /// The image on disk is the one in memory.
    Opened,
    /// A replacement began, and nobody knows yet which image the disk holds.
    Staged,
    /// The replacement is durable.
    Landed,
    /// The host gave the owner up.
    Ended,
}

/// What an image is made of.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Roster {
    /// The membership alone, after the last database retired.
    Directory,
    /// The membership with each live database.
    Members,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only an owner whose image is known may publish or answer.
pub(crate) open spec fn uncertain(moment: Moment) -> bool { moment is Staged || moment is Ended }

pub(crate) open spec fn form(keys: usize) -> Roster {
    if keys == 0 { Roster::Directory } else { Roster::Members }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.familyPublished
pub open spec fn published(sequence: u64) -> bool { sequence > 0 }

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.familySuccessor
pub open spec fn family_successor(stopped: bool, current: u64, next: u64) -> bool {
    !stopped && next as nat == current as nat + 1
}

pub open spec fn following(sequence: u64) -> Option<u64> {
    if sequence < u64::MAX { Some((sequence + 1) as u64) } else { None }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.familyRoster
pub open spec fn whole(members: usize, keys: usize, known: usize) -> bool { members == keys && keys == known }

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.manifestSpace
pub open spec fn manifest_space_spec(room: usize, decoded: usize) -> Option<usize> {
    if decoded as nat + 29 <= room as nat { Some((room - 29 - decoded) as usize) } else { None }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.manifestExtent
pub open spec fn manifest_extent_spec(low: usize, high: usize, ceiling: usize) -> usize {
    if low as nat + high as nat <= ceiling as nat { (low + high) as usize } else { ceiling }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.manifestFits
pub open spec fn manifest_fits_spec(extent: Option<usize>, limit: usize) -> bool {
    match extent {
        Some(size) => size <= limit,
        None => false,
    }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.literalMarker
pub open spec fn literal_marker_spec(count: usize) -> Option<u32> {
    if count > 0 { Some(4294967295) } else { None }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.deltaSource
pub open spec fn delta_source_spec(offset: u32, count: usize, prior: usize, remaining: usize) -> bool {
    if offset == 4294967295 {
        count > 0 && count <= remaining
    } else {
        count > 0 && offset as nat + count as nat <= prior as nat
    }
}

}

/// Whether a scope names a family. The zero scope would let two families share one key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scope != 0))]
pub(crate) fn names_scope(scope: u128) -> bool { scope != 0 }

/// The sequence of a directory that has published nothing. No reader takes an image that carries it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !published(out)))]
pub(crate) fn first_sequence() -> u64 { 0 }

/// The sequence of the next turn, or `None` where the numbers are used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(sequence)))]
pub(crate) fn next_sequence(sequence: u64) -> Option<u64> {
    if sequence < u64::MAX { Some(sequence + 1) } else { None }
}

/// Whether an image carries the sequence of a published turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> published(sequence)))]
pub(crate) fn is_published(sequence: u64) -> bool { sequence != 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (base > 0 && base <= sequence && sequence as nat <= base as nat + turns as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.journalGeneration
pub(super) fn journal_generation(base: u64, sequence: u64, turns: u64) -> bool {
    is_published(base) && sequence >= base && sequence - base <= turns
}

/// The first record includes a 64-byte Logkeeper prefix and a nonempty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (checkpoint > 64 && checkpoint as nat <= frame as nat + 64
        && checkpoint <= committed && committed as nat <= checkpoint as nat + suffix as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.journalLengths
pub(super) fn journal_lengths(checkpoint: u64, committed: u64, frame: u64, suffix: u64) -> bool {
    checkpoint > 64 && checkpoint - 64 <= frame
        && committed >= checkpoint && committed - checkpoint <= suffix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (committed <= length && length <= limit),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.fileCovers
pub(super) fn file_covers(length: u64, committed: u64, limit: u64) -> bool {
    length >= committed && limit >= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (size > 0 && size <= limit)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.sealedSize
pub(super) fn sealed_size(size: u64, limit: u64) -> bool {
    size != 0 && limit >= size
}

/// Only the marker-selected prefix enters the reader. A physical tail
/// cannot count as part of the checkpoint or of the remaining suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (checkpoint as nat + remaining as nat == committed as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.checkpointEnd
pub(super) fn checkpoint_end(committed: u64, remaining: u64, checkpoint: u64) -> bool {
    remaining <= committed && committed - remaining == checkpoint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (remaining == 0 && same_tail && same_image),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.replayComplete
pub(super) fn replay_complete(remaining: u64, same_tail: bool, same_image: bool) -> bool {
    same_tail && same_image && remaining == 0
}

/// A replacement cannot share the predecessor slot, even if a turn still fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!rotating && 0 < base && base <= sequence && sequence as nat <= base as nat + turns as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.canExtend
pub(super) fn can_extend(rotating: bool, base: u64, sequence: u64, turns: u64) -> bool {
    !rotating && journal_generation(base, sequence, turns)
}

/// Both a receipt at the base and later turns spend the same suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> checkpoint <= committed && committed as nat <= checkpoint as nat + limit as nat,
    out matches Some(room) ==> room as nat + committed as nat == checkpoint as nat + limit as nat,
))]
pub(super) fn suffix_space(checkpoint: u64, committed: u64, limit: u64) -> Option<u64> {
    let used = committed.checked_sub(checkpoint)?;
    limit.checked_sub(used)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (payload as nat + overhead as nat <= room as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.recordFits
pub(super) fn record_fits(payload: u64, overhead: u64, room: u64) -> bool {
    overhead <= room && payload <= room - overhead
}

/// The checkpoint is ordinal one. A stationary receipt follows it at
/// ordinal two. The next turn follows every committed physical frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (base <= prior && prior as int - base as int
        + (if dated { 3 } else { 2 }) <= u64::MAX),
    out matches Some(next) ==> next as int == prior as int - base as int
        + (if dated { 3 } else { 2 }),
))]
pub(super) fn next_ordinal(base: u64, prior: u64, dated: bool) -> Option<u64> {
    let turns = prior.checked_sub(base)?;
    turns.checked_add(if dated { 3 } else { 2 })
}

/// The marker advances by the sealed length and the Logkeeper prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> sealed as nat + 64 <= room as nat && committed as nat + sealed as nat + 64 <= u64::MAX,
    out matches Some(next) ==> next as nat == committed as nat + sealed as nat + 64,
))]
pub(super) fn append_extent(committed: u64, sealed: u64, room: u64) -> Option<u64> {
    if !record_fits(sealed, 64, room) { return None; }
    committed.checked_add(sealed + 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sequence == base && !dated)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.receiptDue
pub(super) fn receipt_due(sequence: u64, base: u64, dated: bool) -> bool {
    !dated && base == sequence
}

/// A retained record costs its key, length word and uncompressed bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == manifest_space_spec(room, decoded),
    out is Some <==> decoded as nat + 29 <= room as nat,
    out matches Some(left) ==> left as nat + decoded as nat + 29 == room as nat,
))]
pub(super) fn manifest_space(room: usize, decoded: usize) -> Option<usize> {
    room.checked_sub(25 + 4)?.checked_sub(decoded)
}

/// A leaf combines its header and payload. A fork combines both cached child extents.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == manifest_extent_spec(low, high, usize::MAX),
    (out < usize::MAX) ==> out as nat == low as nat + high as nat,
))]
pub(super) fn manifest_extent(low: usize, high: usize) -> usize {
    if high > usize::MAX - low { usize::MAX } else { low + high }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == manifest_fits_spec(extent, limit),
))]
pub(super) fn manifest_fits(extent: Option<usize>, limit: usize) -> bool {
    match extent {
        Some(bytes) => bytes <= limit,
        None => false,
    }
}

/// A replacement of an empty record still encodes its four-byte decoded size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (edit && encoded == 0)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.dropsRecord
pub(super) fn drops_record(edit: bool, encoded: usize) -> bool {
    encoded == 0 && edit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count > 0 && used as nat + count as nat <= length as nat),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.deltaExtent
pub(super) fn delta_extent(used: usize, count: usize, length: usize) -> bool {
    count != 0 && used <= length && count <= length - used
}

/// An empty unmatched gap emits no run, even between two predecessor copies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == literal_marker_spec(count)))]
pub(super) fn literal_marker(count: usize) -> Option<u32> {
    if count == 0 { None } else { Some(u32::MAX) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DeltaSpan {
    Literal(usize),
    Copy(usize, usize),
    ShortLiteral,
    BadCopy,
}

/// Only a literal spends bytes of the unread delta. A copy always indexes the predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Literal || out is Copy) == delta_source_spec(offset, count, prior, remaining),
    (out is Literal || out is ShortLiteral) == (offset == u32::MAX),
    out matches DeltaSpan::Literal(width) ==> width == count && width <= remaining,
    out matches DeltaSpan::Copy(start, end) ==> start as nat == offset as nat && end as nat == start as nat + count as nat && end <= prior,
))]
pub(super) fn delta_span(offset: u32, count: usize, prior: usize, remaining: usize) -> DeltaSpan {
    if offset == u32::MAX {
        return if delta_extent(0, count, remaining) {
            DeltaSpan::Literal(count)
        } else {
            DeltaSpan::ShortLiteral
        };
    }
    let start = offset as usize;
    if delta_extent(start, count, prior) {
        DeltaSpan::Copy(start, start + count)
    } else {
        DeltaSpan::BadCopy
    }
}

/// Whether the owner stops at `moment`. It stops before it touches the disk, so an error on the way leaves it stopped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> uncertain(moment)))]
pub(crate) fn stops_at(moment: Moment) -> bool {
    match moment {
        Moment::Staged | Moment::Ended => true,
        Moment::Opened | Moment::Landed => false,
    }
}

/// Whether the owner still publishes and answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !stopped))]
pub(crate) fn may_go_on(stopped: bool) -> bool { !stopped }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FamilyTurn { Stopped, Exhausted, Write(u64) }

/// Fence the directory before allocating a sequence or encoding an image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *final(stopped),
    (out is Stopped) == *old(stopped),
    (out is Exhausted) == (!*old(stopped) && current == u64::MAX),
    (out is Write) == (!*old(stopped) && current < u64::MAX),
    out matches FamilyTurn::Write(next) ==> family_successor(*old(stopped), current, next),
))]
pub(crate) fn begin_family(stopped: &mut bool, current: u64) -> FamilyTurn {
    if !may_go_on(*stopped) { return FamilyTurn::Stopped; }
    *stopped = stops_at(Moment::Staged);
    match next_sequence(current) {
        Some(next) => FamilyTurn::Write(next),
        None => FamilyTurn::Exhausted,
    }
}

/// Whether a turn holds each member of the family once: no two of the `members` share a key, and the membership knows as many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(members, keys, known)))]
pub(crate) fn roster_is_whole(members: usize, keys: usize, known: usize) -> bool { members == keys && keys == known }

/// Which form an image with `keys` member keys has. The writer and the reader both ask here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == form(keys)))]
pub(crate) fn roster_form(keys: usize) -> Roster {
    if keys == 0 { Roster::Directory } else { Roster::Members }
}

/// Whether a membership that came without a key knows no live member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(0, 0, known)))]
pub(crate) fn needs_no_key(known: usize) -> bool { known == 0 }

/// Whether a database stands under its own identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == held))]
pub(crate) fn is_identified(named: u128, held: u128) -> bool { named == held }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && recorded == Some(position)),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.memberHead
pub(super) fn member_head(same_database: bool, recorded: Option<u64>, position: u64) -> bool {
    match recorded {
        Some(head) => head == position && same_database,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_key && born == prior_birth && same_root),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.memberIdentity
pub(super) fn member_identity(same_key: bool, born: u64, prior_birth: u64, same_root: bool) -> bool {
    same_key && same_root && prior_birth == born
}

/// A stationary position cannot substitute a different system time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (prior < position || (prior == position && same_cut)),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.memberMotion
pub(super) fn member_motion(prior: u64, position: u64, same_cut: bool) -> bool {
    position > prior || (same_cut && position == prior)
}

/// The installation and the entry found under the issuer's own id must
/// agree. A detached entry is insufficient even at an identical timed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (current && entry == Some((true, true))),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.publishedIssuer
pub(super) fn published_issuer(current: bool, entry: Option<(bool, bool)>) -> bool {
    match entry {
        Some((key, cut)) => current && key && cut,
        None => false,
    }
}

/// Whether a recovery changed a projection that the owner then has to publish.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lineages > 0))]
pub(crate) fn owes_turn(lineages: usize) -> bool { lineages != 0 }

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_receipt_spends_suffix_bytes_even_when_no_turn_is_spent() {
    assert!(can_extend(false, 1, 1, 0));
    assert!(!can_extend(true, 1, 1, 0));
    assert!(!can_extend(false, 1, 2, 0));
    assert_eq!(next_ordinal(12, 12, false), Some(2));
    assert_eq!(next_ordinal(12, 12, true), Some(3));
    assert_eq!(next_ordinal(12, 13, true), Some(4));
    assert_eq!(next_ordinal(12, 11, false), None);
    assert_eq!(next_ordinal(1, u64::MAX - 1, true), None);
    assert_eq!(suffix_space(20, 19, 30), None);
    assert_eq!(suffix_space(20, 51, 30), None);
    let room = suffix_space(20, 32, 86).unwrap();
    assert_eq!(room, 74);
    assert_eq!(append_extent(32, 10, room), Some(106));
    assert_eq!(append_extent(32, 11, room), None);
    assert_eq!(suffix_space(20, 50, 30), Some(0));
    assert_eq!(append_extent(u64::MAX - 65, 1, 65), Some(u64::MAX));
    assert_eq!(append_extent(u64::MAX - 64, 1, 65), None);
    assert!(!record_fits(u64::MAX, 1, u64::MAX));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_stationary_member_keeps_its_identity_and_needs_the_installed_issuer() {
    assert!(member_head(true, Some(0), 0));
    assert!(!member_head(true, None, 0));
    assert!(!member_head(false, Some(8), 8));
    assert!(!member_head(true, Some(7), 8));
    assert!(member_identity(true, 5, 5, true));
    assert!(!member_identity(false, 5, 5, true));
    assert!(!member_identity(true, 5, 4, true));
    assert!(!member_identity(true, 5, 5, false));
    assert!(member_motion(u64::MAX, u64::MAX, true));
    assert!(!member_motion(8, 8, false));
    assert!(!member_motion(8, 7, false));
    assert!(member_motion(8, 9, false));
    assert!(!published_issuer(true, None));
    assert!(!published_issuer(false, Some((true, true))));
    assert!(!published_issuer(true, Some((true, false))));
    assert!(!published_issuer(true, Some((false, true))));
    assert!(published_issuer(true, Some((true, true))));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_physical_tail_cannot_complete_a_divergent_committed_prefix() {
    assert!(!file_covers(17, 18, 19));
    assert!(file_covers(18, 18, 19));
    assert!(file_covers(19, 18, 19));
    assert!(!file_covers(20, 18, 19));
    assert!(!sealed_size(0, 8));
    assert!(sealed_size(8, 8));
    assert!(!sealed_size(9, 8));
    assert!(checkpoint_end(18, 8, 10));
    assert!(!checkpoint_end(18, 9, 10));
    assert!(!checkpoint_end(0, 1, u64::MAX));
    assert!(!replay_complete(1, true, true));
    assert!(!replay_complete(0, false, true));
    assert!(!replay_complete(0, true, false));
    assert!(replay_complete(0, true, true));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_retained_record_spends_the_header_and_decoded_bytes() {
    assert_eq!(manifest_space(28, 0), None);
    assert_eq!(manifest_space(29, 0), Some(0));
    assert_eq!(manifest_space(30, 2), None);
    assert_eq!(manifest_space(usize::MAX, usize::MAX), None);
    assert_eq!(manifest_space(usize::MAX, usize::MAX - 29), Some(0));
    assert_eq!(manifest_space(63, 5).and_then(|left| manifest_space(left, 0)), Some(0));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn cached_manifest_extent_agrees_with_replay_at_the_limit() {
    let tree = manifest_extent(manifest_extent(29, 5), manifest_extent(29, 0));
    for limit in [62, 63, 64] {
        let replay = manifest_space(limit, 5).and_then(|room| manifest_space(room, 0));
        assert_eq!(manifest_fits(Some(tree), limit), replay.is_some());
    }
    assert!(!manifest_fits(None, usize::MAX));
    assert_eq!(manifest_extent(usize::MAX - 2, 3), usize::MAX);
    assert!(!manifest_fits(Some(manifest_extent(29, usize::MAX)), usize::MAX - 1));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_journal_receipt_and_delta_must_fit_the_selected_checkpoint() {
    assert!(!journal_generation(0, 0, 64));
    assert!(!journal_generation(2, 1, 64));
    assert!(journal_generation(u64::MAX - 64, u64::MAX, 64));
    assert!(!journal_generation(1, 66, 64));
    assert!(journal_lengths(65, 66, 1, 1));
    assert!(!journal_lengths(64, 64, 1, 1));
    assert!(!journal_lengths(65, 64, 1, 1));
    assert!(!journal_lengths(65, 67, 1, 1));
    assert!(journal_lengths(u64::MAX, u64::MAX, u64::MAX, 0));
    assert!(receipt_due(7, 7, false));
    assert!(!receipt_due(7, 7, true));
    assert!(!receipt_due(8, 7, false));
    assert!(!delta_extent(0, 0, 0));
    assert!(delta_extent(usize::MAX - 1, 1, usize::MAX));
    assert!(!delta_extent(usize::MAX, 1, usize::MAX));
    assert!(!delta_extent(1, 1, 0));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_family_turn_fences_retries_before_encoding_and_never_wraps() {
    let mut stopped = stops_at(Moment::Opened);
    assert!(!is_published(first_sequence()));
    assert!(matches!(begin_family(&mut stopped, 0), FamilyTurn::Write(1)));
    assert!(matches!(begin_family(&mut stopped, 0), FamilyTurn::Stopped));
    stopped = stops_at(Moment::Opened);
    assert!(matches!(begin_family(&mut stopped, u64::MAX - 1), FamilyTurn::Write(u64::MAX)));
    assert!(is_published(u64::MAX));
    stopped = stops_at(Moment::Landed);
    assert!(matches!(begin_family(&mut stopped, u64::MAX), FamilyTurn::Exhausted));
    assert!(matches!(begin_family(&mut stopped, u64::MAX), FamilyTurn::Stopped));
    assert!(roster_is_whole(0, 0, 0));
    assert!(roster_is_whole(2, 2, 2));
    assert!(!roster_is_whole(2, 1, 1));
    assert!(!roster_is_whole(1, 1, 2));
}
