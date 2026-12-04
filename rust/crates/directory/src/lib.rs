//! The cell's registers on the object store (IDEAL draft 4 §7 to §9, SPEC r4 §5): `route/`, `name/`, `member/` and
//! `due/`, each key a conditional-put register ([`registers`]) over a [`ConditionalStore`] ([`store`]).
//!
//! Who writes a database is decided by its head register alone, through Logkeeper's seal; nothing here does. Routes,
//! members and timers are inert hints (T9), and a name record has three states, none an intent.
//!
//! Backends: [`FileStore`] for development and simulation, and `S3Store` (feature `s3`) in production, on S3's
//! conditional writes.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use rtdb_types::{Anomaly, AnomalyCategory};
use serde::{Deserialize, Serialize};

mod directory_io;
pub use directory_io::open_for_sync;

pub mod registers;
pub mod store;
#[cfg(feature = "s3")]
pub mod s3;

pub use registers::{
    AliasKind, Db, DueKind, DueMarker, LossRecord, LossStage, MaskingMark, MemberKey, MemberRecord, MemberRole, NameRecord, NamedRecord, PoolDomainRecord, Registers, RetryId, RetryRecord, RetryTimer, RouteRecord, SurvivingCut,
    SegmentSubject, SubjectMember, Tagged, Tier,
    records_format_gate,
};
pub use store::{ConditionalStore, Expect, FileStore, Put, Tag};
#[cfg(feature = "s3")]
pub use s3::S3Store;

/// A record or page format version (OD-SP22).
pub type FormatVersion = u32;
/// Milliseconds since the Unix epoch, by the writer's or the reader's clock.
pub type Millis = i64;

/// The code of an anomaly after which a write may or may not have applied: re-read before acting.
pub const OUTCOME_UNKNOWN: &str = "rtdb.directory/outcome-unknown";

pub fn now_ms() -> Millis {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as Millis).unwrap_or(0)
}

macro_rules! component {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self { Self(value.into()) }
            pub fn as_str(&self) -> &str { &self.0 }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
        }
    };
}

component!(
    /// A pool: the unit of compute isolation. Leads every pool-written register key.
    Pool
);
component!(
    /// A cell. Leads every route key.
    Cell
);
component!(
    /// A storage domain: the unit of object and key isolation.
    Domain
);
component!(
    /// A node id, as named by the node's certificate. Members are keyed by it, never by a key digest.
    NodeId
);

pub(crate) fn outcome_unknown(message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, OUTCOME_UNKNOWN, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(role: MemberRole, reads_up_to: FormatVersion, draining: bool, expires_at: Millis) -> MemberRecord {
        MemberRecord {
            role, zone: "z".into(), addr: "127.0.0.1:1".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to, draining, utilization: 0.0, expires_at,
        }
    }

    #[test]
    fn the_format_gate_opens_only_as_far_as_every_unexpired_member_reads() {
        let pool = [
            member(MemberRole::Node, 3, false, 10), member(MemberRole::Worker, 2, true, 10), member(MemberRole::Node, 1, false, 5),
        ];
        assert_eq!(records_format_gate(&pool, 6), Some(2), "a draining worker still counts, an expired node does not");
        assert_eq!(records_format_gate(&pool, 4), Some(1));
        assert_eq!(records_format_gate(&pool, 10), None, "a pool with no unexpired member opens nothing");
    }

    #[test]
    fn a_node_is_a_candidate_for_every_floor_up_to_what_it_reads_and_a_worker_never_is() {
        let node = member(MemberRole::Node, 2, false, 10);
        assert!(node.is_candidate(0, Some(1)));
        assert!(node.is_candidate(0, Some(2)));
        assert!(!node.is_candidate(0, Some(3)));
        let worker = member(MemberRole::Worker, 2, false, 10);
        assert!(!worker.is_candidate(0, None));
        assert!(worker.is_worker(0) && !worker.is_worker(10));
    }
}
