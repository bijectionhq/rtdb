//! Certified log cutoff construction.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use super::log_cutoff::{self, TimedLogCutoff};

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimedLogCutoff {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (before.0 > 0 && log_cutoff::names_a_certificate(certificate_sha256@)),
        out matches Ok(cutoff) ==> cutoff.parts() == (before.0, certificate_sha256@),
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::TIMED_LOG_CUTOFF),
    ))]
    pub fn new(before: Timestamp, certificate_sha256: [u8; 32]) -> Result<Self> {
        Self::certified(before, certificate_sha256, uncertified_cutoff)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(rtdb_value::errors::TIMED_LOG_CUTOFF)))]
fn uncertified_cutoff() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::TIMED_LOG_CUTOFF, "A timed log cutoff needs a positive time and exact certificate digest")
}
