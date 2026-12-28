//! The predecessor covered by an exact advertisement read or a certified segment fence.
//!
//! `verification/verus/seat_ownership` mounts this file. An absence only nominates a fence: the keepers still refuse one
//! while they hear the writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a settled read of the writer's advertisement key returned.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Advertised {
    /// A miss the provider's tagged-absence guarantee certifies.
    CertifiedMiss,
    /// A record, for `same_writer` or another writer key, whose lease ends at `expires_at_millis`.
    Named { same_writer: bool, expires_at_millis: i64 },
}

/// Why the writer is absent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExactNegative {
    /// No advertisement exists.
    CertifiedMiss,
    /// The writer's advertisement, whose lease ended at or before the read started.
    Expired,
    /// The node advertises another writer key.
    OtherWriter,
}

/// The negative a read issued at `read_start` settles, or `None` while the writer's own lease was live at that instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Advertised::CertifiedMiss => Some(ExactNegative::CertifiedMiss),
        Advertised::Named { same_writer, expires_at_millis } => if !same_writer {
            Some(ExactNegative::OtherWriter)
        } else if read_start < expires_at_millis {
            None
        } else {
            Some(ExactNegative::Expired)
        },
    },
))]
pub fn exact_negative(read: Advertised, read_start: i64) -> Option<ExactNegative> {
    match read {
        Advertised::CertifiedMiss => Some(ExactNegative::CertifiedMiss),
        Advertised::Named { same_writer, expires_at_millis } => {
            if !same_writer {
                Some(ExactNegative::OtherWriter)
            } else if read_start < expires_at_millis {
                None
            } else {
                Some(ExactNegative::Expired)
            }
        }
    }
}

/// Whether an absence settled for the head at `subject` covers the head at `version`, of the same writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (subject == version && same_writer),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.covers
pub fn covers(subject: u64, version: u64, same_writer: bool) -> bool {
    subject == version && same_writer
}

/// A quorum fence covers only the installation named by the checked head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (installation == fenced),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.fenceMatches
pub fn fence_matches(installation: u128, fenced: u128) -> bool {
    installation == fenced
}

#[test]
fn a_fence_must_match_all_bits_of_the_installation() {
    let installation = (1_u128 << 127) | 9;
    assert!(fence_matches(installation, installation));
    assert!(!fence_matches(installation, 9));
    assert!(!fence_matches(installation, installation + 1));
}

#[test]
fn a_lease_live_at_the_read_start_is_never_absent() {
    let named = |same_writer, expires_at_millis| Advertised::Named { same_writer, expires_at_millis };
    assert_eq!(exact_negative(named(true, 11), 10), None);
    assert_eq!(exact_negative(named(true, 10), 10), Some(ExactNegative::Expired));
    assert_eq!(exact_negative(named(false, 11), 10), Some(ExactNegative::OtherWriter));
    assert_eq!(exact_negative(Advertised::CertifiedMiss, 10), Some(ExactNegative::CertifiedMiss));
    assert!(covers(7, 7, true) && !covers(7, 8, true) && !covers(7, 7, false));
}
