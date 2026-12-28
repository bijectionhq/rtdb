//! A recovery bucket that the witness admitted, with the key that it opened for it.
//!
//! The fields are private to this module, so no reader changes the window, the time or the floor that the witness gave, and
//! each use of the key can check the bucket again.

use rtdb_value::error::public;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_recovery_proof::{Bucket, Window, cell::LiveBucket, check_live_bucket};
use rtdb_keys::DataKey;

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

    pub fn window(&self) -> Window { self.live.window }
    pub(super) fn witnessed_now(&self) -> Timestamp { self.witnessed_now }
    pub(super) fn key(&self) -> &DataKey { &self.key }

    pub(super) fn check(&self, expected: &Bucket) -> Result<()> {
        check_live_bucket(expected, &self.live.bucket, self.live.window, self.witnessed_now)
    }

    /// `at` is the version of the cut on the database's own line, as the floor is. The log position of the cut is another number
    /// after a restore in place and in a replacement.
    pub(super) fn check_cut(&self, expected: &Bucket, at: Version) -> Result<()> {
        self.check(expected)?;
        if rtdb_domain::cut_selection::cut_retired(self.live.restorable_floor.0, at.0) {
            return Err(Anomaly::from_code(
                public::CUT_RETIRED.code(), "Recovery request precedes the signed restorable floor",
            ));
        }
        Ok(())
    }
}
