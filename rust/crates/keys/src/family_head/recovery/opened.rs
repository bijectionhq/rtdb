//! A recovery bucket that the witness admitted, with the key that it opened for it.
//!
//! The fields are private to this module, so no reader changes the window, the time or the floor that the witness gave, and
//! each use of the key can check the bucket again.

use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};

use super::{Bucket, Window, cell::LiveBucket, check_live_bucket};
use crate::DataKey;

/// The live bucket that one fresh witness read found, the time of that read and a key of the bucket.
#[must_use]
pub struct EligibleBucket {
    live: LiveBucket,
    witnessed_now: Timestamp,
    key: DataKey,
}

impl EligibleBucket {
    /// `live` and `witnessed_now` come from one witness read. An authority opens `key` after it.
    pub(super) fn opened(live: LiveBucket, witnessed_now: Timestamp, key: DataKey) -> Self {
        Self { live, witnessed_now, key }
    }

    pub(super) fn window(&self) -> Window { self.live.window }
    pub(super) fn witnessed_now(&self) -> Timestamp { self.witnessed_now }
    pub(super) fn key(&self) -> &DataKey { &self.key }

    pub(super) fn check(&self, expected: &Bucket) -> Result<()> {
        check_live_bucket(expected, &self.live.bucket, self.live.window, self.witnessed_now)
    }

    pub(super) fn check_cut(&self, expected: &Bucket, through: u64) -> Result<()> {
        self.check(expected)?;
        if through < self.live.restorable_floor {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::CutRetired).code(), "Recovery request precedes the signed restorable floor",
            ));
        }
        Ok(())
    }
}
