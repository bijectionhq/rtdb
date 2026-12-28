//! Restore marker placement and key release, and the text of the bytes that a kept vote holds.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a released record showed about its claim to be a restore marker.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: record_release
pub(super) enum Evidence<E> {
    NoDigest,
    Gone,
    Restored,
    Other,
    /// The plaintext disagrees with the signed commitment.
    Disagrees,
    /// The read failed without resolving the claim.
    Unknown(E),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: record_release = RTDB.Writer.RecordRelease.checkedOpening
pub(super) open spec fn checked_opening_spec<T, E>(candidate: T, check: Result<bool, E>) -> Result<Option<T>, E> {
    match check {
        Err(reason) => Err(reason),
        Ok(matches_header) => if matches_header { Ok(Some(candidate)) } else { Ok(None) },
    }
}

// lean-link: record_release = RTDB.Writer.RecordRelease.placed
pub(super) open spec fn placed(position: u64, version: u64, at: u64, stream: u32, addressed: u64) -> bool {
    position == at && version == addressed && stream == 0
}

// lean-link: record_release = RTDB.Writer.RecordRelease.release
pub(super) open spec fn release<E>(evidence: Evidence<E>) -> Result<bool, E> {
    match evidence {
        Evidence::NoDigest => Ok(true),
        Evidence::Gone => Ok(false),
        Evidence::Restored => Ok(false),
        Evidence::Other => Ok(true),
        Evidence::Disagrees => Ok(true),
        Evidence::Unknown(error) => Err(error),
    }
}

/// The ASCII code of a digit: `0` to `9`, then `a` to `f`.
pub open spec fn digit(value: int) -> int {
    if value < 10 { 48 + value } else { 87 + value }
}

}

/// The caller maps a proven mismatch to its format-specific fault.
/// An unresolved check propagates its original failure, even for an otherwise valid opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == checked_opening_spec(candidate, check)))]
pub(super) fn checked_opening<T, E>(candidate: T, check: Result<bool, E>) -> Result<Option<T>, E> {
    match check {
        Ok(true) => Ok(Some(candidate)),
        Ok(false) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Keep the encoded header and any restore opening together, only for the payload that was sealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if encoded == sealed { Some(candidate) } else { None },
))]
pub(super) fn sealed_header<H>(candidate: H, encoded: [u8; 32], sealed: [u8; 32]) -> Option<H> {
    #[cfg(verus_keep_ghost)]
    proof! { if encoded@ =~= sealed@ { assert(encoded =~= sealed); } }
    if encoded == sealed { Some(candidate) } else { None }
}

/// A restore marker must agree with both the physical log position and the version on the Home stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(position, version, at, stream, addressed)))]
pub(super) fn marker_fits(position: u64, version: u64, at: u64, stream: u32, addressed: u64) -> bool {
    position == at && stream == 0 && version == addressed
}

/// Only a proven disagreement resolves a failed payload opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if mismatch { Evidence::<E>::Disagrees } else { Evidence::Unknown(error) },
))]
pub(super) fn opening_failure_step<E>(mismatch: bool, error: E) -> Evidence<E> {
    if mismatch { Evidence::Disagrees } else { Evidence::Unknown(error) }
}

/// Only a mismatch of the plaintext commitment settles a failed opening against the claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == release(evidence)))]
pub(super) fn may_puncture<E>(evidence: Evidence<E>) -> Result<bool, E> {
    match evidence {
        Evidence::NoDigest | Evidence::Other | Evidence::Disagrees => Ok(true),
        Evidence::Gone | Evidence::Restored => Ok(false),
        Evidence::Unknown(why) => Err(why),
    }
}

/// The hexadecimal digit of a number below 16.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value < 16,
    ensures out == digit(value as int),
))]
fn hex_digit(value: u8) -> u8 {
    if value > 9 { 87 + value } else { 48 + value }
}

/// The two hexadecimal digits of a byte, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == digit(byte as int / 16),
        out.1 == digit(byte as int % 16),
))]
pub(crate) fn hex_pair(byte: u8) -> (u8, u8) {
    (hex_digit(byte / 16), hex_digit(byte % 16))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_failed_check_neither_releases_the_opening_nor_reports_a_mismatch() {
        let opened = (7, 9);
        assert_eq!(checked_opening(opened, Err(41)), Err(41));
        assert_eq!(checked_opening::<_, u8>(opened, Ok(false)), Ok(None));
        assert_eq!(checked_opening::<_, u8>(opened, Ok(true)), Ok(Some(opened)));
    }

    #[test]
    fn the_restore_opening_cannot_escape_a_mismatched_header() {
        let candidate = (7, Some(11));
        let mut encoded = [3; 32];
        assert_eq!(sealed_header(candidate, encoded, [3; 32]), Some(candidate));
        encoded[31] = 4;
        assert_eq!(sealed_header(candidate, encoded, [3; 32]), None);
    }

    #[test]
    fn a_restore_binds_both_coordinates_on_home() {
        assert!(marker_fits(3, 5, 3, 0, 5));
        assert!(!marker_fits(3, 5, 5, 0, 5));
        assert!(!marker_fits(3, 5, 3, 0, 3));
        assert!(!marker_fits(3, 5, 3, 1, 5));
    }

    #[test]
    fn a_failed_opening_can_only_release_a_key_for_a_proven_disagreement() {
        assert_eq!(may_puncture(Evidence::Unknown(41)), Err(41));
        for evidence in [Evidence::Gone, Evidence::Restored] {
            assert_eq!(may_puncture::<()>(evidence), Ok(false));
        }
        for evidence in [Evidence::Other, Evidence::Disagrees, Evidence::NoDigest] {
            assert_eq!(may_puncture::<()>(evidence), Ok(true));
        }
    }

    #[test]
    fn each_byte_has_the_digits_that_the_formatter_writes() {
        for byte in 0..=u8::MAX {
            let (high, low) = hex_pair(byte);
            assert_eq!([high, low].map(char::from).iter().collect::<String>(), format!("{byte:02x}"));
        }
    }
}
