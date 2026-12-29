//! Key bucket access and the evidence required of primary and recovery media.

use std::time::Duration;

use async_trait::async_trait;
use bijection_effects::Monotonic;
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, Retry};

use crate::keystore::KeyPosture;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod bucket_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod media_step;
use bucket_step::Unfit;

/// What a provider reports about one key bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BucketPosture {
    pub region: String,
    /// Versioning was never enabled. A suspended bucket may still hold old
    /// versions, so it counts as drift. AWS Backup for S3 requires
    /// versioning, so this also rules out a backup plan.
    pub versioning_never_enabled: bool,
    pub replication: bool,
    pub object_lock: bool,
    /// The name under which an object store outside this process answers for the bucket. `None` for a directory or
    /// memory, whose settings nobody else can confirm.
    pub object_store: Option<String>,
}

impl BucketPosture {
    fn settings(&self) -> media_step::Settings {
        media_step::Settings {
            never_versioned: self.versioning_never_enabled, replicated: self.replication, locked: self.object_lock,
        }
    }
}

/// What keeps the primary bucket from forgetting a destroyed key, whatever the replica shows.
pub(crate) fn alone_drift(primary: &BucketPosture) -> Option<String> {
    media_step::drift(primary.settings(), primary.settings(), false).primary.then(|| kept_copies("primary"))
}

fn kept_copies(role: &str) -> String { format!("{role} key bucket is versioned, replicated or locked") }

pub(crate) fn key_drift(role: &str, key: &KeyPosture, bucket: &BucketPosture) -> Vec<String> {
    let mut drift = Vec::new();
    if !media_step::wraps(media_step::WrappingKey {
        multi_region: key.multi_region, enabled: key.enabled, symmetric: key.symmetric,
    }) {
        drift.push(format!("{role} domain key is not an enabled symmetric multi-Region key"));
    }
    if key.region != bucket.region {
        drift.push(format!("{role} domain key and bucket are in different regions"));
    }
    drift
}

/// What keeps two buckets from forgetting a destroyed key in two regions. Empty when nothing does.
pub(crate) fn pair_drift(primary: &BucketPosture, replica: &BucketPosture) -> Vec<String> {
    let found = media_step::drift(primary.settings(), replica.settings(), primary.region == replica.region);
    let mut drift = Vec::new();
    for (role, drifted) in [("primary", found.primary), ("replica", found.replica)] {
        if drifted {
            drift.push(kept_copies(role));
        }
    }
    if found.one_region {
        drift.push("the replica key bucket is in the primary region".to_owned());
    }
    drift
}

/// One key bucket. Object bytes never leave the bucket except through `get`.
#[async_trait]
pub trait KeyBucket: Send + Sync {
    async fn posture(&self) -> Result<BucketPosture>;
    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>>;
    /// Create-only. `false` if the name is already bound; its bytes are unchanged.
    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool>;
    /// Replaces whatever the name holds. In an unversioned bucket the previous bytes leave no readable copy. A provider may
    /// refuse a replace that meets another writer, and the caller then repeats it.
    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()>;
}

/// How long the settings of the recovery region are waited for. It is then out of reach, as after a refusal that a retry may end.
const RECOVERY_LIMIT: Duration = Duration::from_secs(5);

impl From<Unfit<Anomaly>> for Anomaly {
    fn from(unfit: Unfit<Anomaly>) -> Self {
        match unfit {
            Unfit::Unanswered(error) | Unfit::Refused(error) => error,
        }
    }
}

/// `read` of the recovery region's settings, for at most [`RECOVERY_LIMIT`].
pub(crate) async fn of_recovery<T>(clock: &dyn Monotonic, read: impl Future<Output = Result<T>>) -> std::result::Result<T, Unfit<Anomaly>> {
    tokio::select! {
        biased;
        read = read => read.map_err(|error| match error.retry() {
            Retry::Never => Unfit::Refused(error),
            Retry::Now | Retry::Later | Retry::ResolveFirst => Unfit::Unanswered(error),
        }),
        () = clock.sleep(RECOVERY_LIMIT) => Err(Unfit::Unanswered(Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(), "The recovery region does not answer for its key bucket",
        ))),
    }
}
