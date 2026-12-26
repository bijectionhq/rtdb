//! Checkpoint sequence encoding, envelope bounds and mirror publication.

#[cfg(verus_keep_ghost)]
use vstd::{
    bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes, spec_u64_to_le_bytes_open, spec_u64_to_le_bytes_to_open},
    prelude::*,
};

/// The metadata begins with the number of the last decision in the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == spec_u64_to_le_bytes(sequence)))]
pub(super) fn stamped(sequence: u64) -> [u8; 8] {
    let bytes = [
        (sequence & 255) as u8, ((sequence >> 8u64) & 255) as u8,
        ((sequence >> 16u64) & 255) as u8, ((sequence >> 24u64) & 255) as u8,
        ((sequence >> 32u64) & 255) as u8, ((sequence >> 40u64) & 255) as u8,
        ((sequence >> 48u64) & 255) as u8, ((sequence >> 56u64) & 255) as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        spec_u64_to_le_bytes_to_open(sequence);
        assert(bytes@ =~= spec_u64_to_le_bytes_open(sequence));
    }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spec_u64_from_le_bytes(bytes@)))]
pub(super) fn unstamped(bytes: [u8; 8]) -> u64 {
    u64::from_le_bytes(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == [0u8; 32usize]))]
pub(super) fn standalone_key() -> [u8; 32] {
    [0; 32]
}

/// A four-byte CRC follows the checkpoint body, whose fixed header alone needs 64 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (matching_format && size >= 68),
    out matches Some(end) ==> 64 <= end && end as int + 4 == size,
))]
pub(super) fn after(size: usize, matching_format: bool) -> Option<usize> {
    if size < 68 || !matching_format { None } else { Some(size - 4) }
}

/// A held floor can end collection early. Reaching an intermediate
/// stride requires another turn, even if all host frames are current.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (trimmed && (floor != target || target >= head)),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.captureReady
pub(super) fn capture_ready(trimmed: bool, floor: u64, target: u64, head: u64) -> bool {
    trimmed && (floor != target || target >= head)
}

/// Once a rename can take effect the mirror owns subsequent writes.
/// Only successful publication changes the checkpoint sequence.
#[derive(Clone, Copy)]
// lean-link: embedded_wal
pub(super) enum Publication { Copying, Uncertain, Settled }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (publication is Copying)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.mayInstall
pub(super) fn may_install(publication: Publication) -> bool {
    matches!(publication, Publication::Copying)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(publication is Copying)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.switches
pub(super) fn switches(publication: Publication) -> bool {
    !may_install(publication)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!mirrored || publication is Uncertain),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.mustStop
pub(super) fn must_stop(publication: Publication, mirrored: bool) -> bool {
    matches!(publication, Publication::Uncertain) || !mirrored
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.publishedCheckpoint
pub(super) open spec fn published_checkpoint(publication: Publication, previous: u64, captured: u64) -> u64 {
    if publication is Settled { captured } else { previous }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == published_checkpoint(publication, previous, captured)))]
pub(super) fn covered(publication: Publication, previous: u64, captured: u64) -> u64 {
    if matches!(publication, Publication::Settled) { captured } else { previous }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn coverage_is_little_endian_and_requires_a_complete_envelope() {
    for sequence in [0, 0x1122_3344_5566_7788, u64::MAX] {
        assert_eq!(stamped(sequence), sequence.to_le_bytes());
        assert_eq!(unstamped(stamped(sequence)), sequence);
    }
    assert_eq!(after(67, true), None);
    assert_eq!(after(68, false), None);
    assert_eq!(after(68, true), Some(64));
    assert_eq!(after(usize::MAX, true), Some(usize::MAX - 4));
}
