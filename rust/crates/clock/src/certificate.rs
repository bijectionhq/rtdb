//! An endpoint stops accepting a certificate when the host can no longer establish its validity.

use std::time::Duration;

use bijection_effects::WallTime;
use rtdb_value::time::DEFAULT_MAX_BEHIND_US;

#[path = "certificate_end_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_end_step;

/// How far a host's wall clock may be behind the time (premise X-19): the bound that a keeper's clock keeps (X-7), because
/// the same service disciplines both. A host that is further behind uses a certificate past its end by the rest.
pub const HOST_WALL_BEHIND: Duration = Duration::from_micros(DEFAULT_MAX_BEHIND_US);

/// The host wall reading from which a certificate that ends at `not_after` counts as expired, because the time can then be
/// at its end (Lean `RTDB.Trust.CertificateEnd`).
pub fn certificate_cutoff(not_after: WallTime) -> WallTime {
    let cutoff = certificate_end_step::earlier(not_after.as_micros(), DEFAULT_MAX_BEHIND_US);
    WallTime::from_micros(certificate_end_step::expiry(cutoff, i64::MIN))
}

#[test]
fn the_host_lag_cannot_move_expiry_before_the_earliest_reading() {
    assert_eq!(certificate_cutoff(WallTime::MIN), WallTime::MIN);
    for (expiry, cutoff) in [(0, -500_000), (i64::MIN + 499_999, i64::MIN),
        (i64::MIN + 500_000, i64::MIN), (i64::MIN + 500_001, i64::MIN + 1)] {
        assert_eq!(certificate_cutoff(WallTime::from_micros(expiry)).as_micros(), cutoff);
    }
}
