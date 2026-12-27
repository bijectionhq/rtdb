//! Checkpoint sequence encoding, envelope bounds and keeper prefix coverage.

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

/// Rotation must reproduce the whole retained interval even if no pin
/// protects the oldest surviving observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (floor == captured_floor && head == captured_head),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.captureReady
pub(super) fn capture_ready(floor: u64, head: u64, captured_floor: u64, captured_head: u64) -> bool {
    floor == captured_floor && head == captured_head
}

/// Keep every decision beyond the captured cut in the keeper's suffix.
/// The accepted local end must agree with the keeper before retiring bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (previous <= captured && captured <= accepted && accepted == keeper_end),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.coversPrefix
pub(super) fn covers_prefix(previous: u64, captured: u64, accepted: u64, keeper_end: u64) -> bool {
    previous <= captured && captured <= accepted && accepted == keeper_end
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn coverage_requires_a_held_non_regressing_prefix() {
    assert!(covers_prefix(2, 2, 3, 3));
    assert!(covers_prefix(2, 3, 3, 3));
    assert!(covers_prefix(0, 0, 0, 0));
    assert!(!covers_prefix(2, 1, 3, 3));
    assert!(!covers_prefix(2, 4, 3, 3));
    assert!(!covers_prefix(2, 2, 3, 2));
    assert!(!covers_prefix(2, 2, 3, 4));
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
