use crate::{error::{Anomaly, Result}, timestamp::{EpochError, Timestamp}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "epoch_timestamp_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epoch_timestamp_step;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) == (0 <= nanos < 1_000_000_000 && i64::MIN <= seconds * 1_000_000 + nanos / 1_000 <= i64::MAX),
    out matches Ok(at) ==> at.0 * 1_000 <= seconds * 1_000_000_000 + nanos < (at.0 + 1) * 1_000,
    out matches Err(refusal) ==> refusal.message is Some,
    out matches Err(refusal) ==> refusal.raised_by(
        if 0 <= nanos < 1_000_000_000 { crate::errors::TIME_OVERFLOW } else { crate::errors::INVALID_INSTANT }),
))]
pub fn from_epoch_parts(seconds: i64, nanos: i32) -> Result<Timestamp> {
    match epoch_timestamp_step::from_parts(seconds, nanos) {
        Ok(at) => Ok(at),
        Err(EpochError::InvalidNanos) => Err(Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second")),
        Err(EpochError::Overflow) => Err(Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds microsecond timestamp range")),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(crate::errors::TIME_OVERFLOW),
    out.message is Some,
))]
pub(crate) fn no_following_chronon() -> Anomaly {
    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Timestamp has no following chronon")
}

#[cfg(verus_keep_ghost)]
verus! {
// The refusal contract leaves the wording open, so it does not determine a unique Anomaly.
impl vstd::std_specs::convert::FromSpecImpl<crate::timestamp::NoFollowingChronon> for Anomaly {
    open spec fn obeys_from_spec() -> bool { false }
    closed spec fn from_spec(_: crate::timestamp::NoFollowingChronon) -> Self { arbitrary() }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<crate::timestamp::NoFollowingChronon> for Anomaly {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.raised_by(crate::errors::TIME_OVERFLOW),
        out.message is Some,
    ))]
    fn from(_: crate::timestamp::NoFollowingChronon) -> Self { no_following_chronon() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn epoch_floor_preserves_both_limits_and_refusal_priority() {
    let refusal = Anomaly::from(Timestamp::MAX.next().unwrap_err());
    assert_eq!(refusal.code, crate::errors::TIME_OVERFLOW);
    assert!(refusal.message.is_some());
    for at in [Timestamp::MIN, Timestamp(-1), Timestamp(0), Timestamp::MAX] {
        let (seconds, nanos) = at.epoch_parts();
        assert_eq!(from_epoch_parts(seconds, nanos + 999).unwrap(), at);
    }
    assert_eq!(from_epoch_parts(i64::MAX, -1).unwrap_err().code, crate::errors::INVALID_INSTANT);
    assert_eq!(from_epoch_parts(i64::MIN, 1_000_000_000).unwrap_err().code, crate::errors::INVALID_INSTANT);
    assert_eq!(from_epoch_parts(i64::MAX, 0).unwrap_err().code, crate::errors::TIME_OVERFLOW);
}
