//! Due timers are the pool-scoped markers for database and segment work.
//!
//! ## Timers
//!
//! A timer is a create-only marker. Its key is its whole meaning: the pool, the time it is due, the reason and the
//! database or segment it is about. `<hh>` is two hex digits of the id's hash, so 256 prefixes spread the listing and
//! S3's request rate per prefix; the runner of `hh` is `rank(hh, members)[0]` (SPEC r4 §5.5). `<at>` is zero-padded
//! milliseconds, so a listing returns a prefix's markers earliest first and stops at the first not yet due. A pool node
//! never lists, fires or deletes another pool's timers.
//!
//! A marker is never moved or overwritten, so two arms never race: arming the same `(db, kind, at)` twice is one
//! marker, and arming another `at` is another marker. The P4 table needed a fold-position rank (`owed_rank`) because
//! its due item was one mutable cell per `(db_id, reason)` that a newer fold and an older one could both overwrite; with
//! create-only markers no write can displace another, so no rank is kept. What replaces it is the fire rule: a fired
//! marker wakes or acts on its database, whose own folded obligations then decide what is owed, and only after that is
//! the marker deleted. An obsolete marker therefore costs one wake, never a missed deadline.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Db, FORMAT, component, list_all};
use crate::directory::{Millis, Pool};
use crate::directory::store::{ConditionalStore, Expect, Put};

/// The number of hashed timer prefixes: two hex digits.
pub const DUE_PREFIXES: u16 = 256;

/// Why a timer fires (SPEC r4 §5.5, and the storage lane's kinds).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DueKind {
    /// `orphan/<S>`: armed before a failover's or planned move's CAS for the segment `S` the CAS fences, its subject in
    /// the body. Fence `S`; if the head still names it, its writer is silent: fail it over.
    Orphan,
    /// `awake/<db>`: armed on winning a wake. Head still `Hot` and its writer silent: request failover, then park.
    Awake,
    /// `unbound/<db>`: armed before a create. No name binds the head: end it.
    Unbound,
    /// `fork/<C>`: armed before a fork. Edge still pending, or no name binds `C`: end it.
    Fork,
    /// `fork_edge/<C>`: armed before a fork opens its edge, naming the parent. Close the edge and release its hold:
    /// by then `C` never bound, ended, or bound and only the edge's own close failed.
    ForkEdge,
    /// `dispose/<db>`: armed before a drop; drives disposal by reachability.
    Dispose,
    /// `fence/<S>`: a declared loss retries `fence(S)`.
    Fence,
    /// An erasure's puncture deadline, `erase_by − L_key`. Armed before the erase is acknowledged.
    Erasure,
    /// Collection of retired files (GC by reachability).
    Collect,
    /// The erasure-verification sample.
    Sweep,
    /// `pin_expiry/<db>`: a history pin's folded expiry. Reach the database's writer, waking it if parked, so that a
    /// fold past the expiry drops the pin and the next root and collection let its history go.
    PinExpiry,
    /// `source/<db>`: a parked database's external source poll. Ask upstream for its offsets or high-water mark only,
    /// never a payload; wake the database if upstream is past the folded cursor, else poll again later.
    Source,
}

impl DueKind {
    pub const ALL: [Self; 12] = [
        Self::Orphan, Self::Awake, Self::Unbound, Self::Fork, Self::ForkEdge, Self::Dispose, Self::Fence, Self::Erasure,
        Self::Collect, Self::Sweep, Self::PinExpiry, Self::Source,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Orphan => "orphan",
            Self::Awake => "awake",
            Self::Unbound => "unbound",
            Self::Fork => "fork",
            Self::ForkEdge => "fork_edge",
            Self::Dispose => "dispose",
            Self::Fence => "fence",
            Self::Erasure => "erasure",
            Self::Collect => "collect",
            Self::Sweep => "sweep",
            Self::PinExpiry => "pin_expiry",
            Self::Source => "source",
        }
    }

    fn parse(text: &str) -> Option<Self> { Self::ALL.into_iter().find(|kind| kind.as_str() == text) }

    /// `orphan` and `fence`: the id is a segment's, and the body carries the [`SegmentSubject`] it fences.
    pub fn is_segment(self) -> bool { matches!(self, Self::Orphan | Self::Fence) }
}

/// One timer: `due/<pool>/<hh>/<at>/<kind>/<id>`. The key is the whole marker; `id` is a database id (`Db`'s simple
/// form) or, for `orphan` and `fence`, a segment id in hex.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueMarker {
    pub pool: Pool,
    /// Milliseconds since the Unix epoch.
    pub at: Millis,
    pub kind: DueKind,
    pub id: String,
}

/// The hashed timer prefix of an id: the first byte of SHA-256 over it.
pub fn due_prefix(id: &str) -> u8 {
    Sha256::digest(id.as_bytes())[0]
}

impl DueMarker {
    /// A marker about database `db`.
    pub fn of_db(pool: Pool, at: Millis, kind: DueKind, db: Db) -> Self { Self { pool, at, kind, id: db.to_string() } }

    /// A marker about segment `segment`.
    pub fn of_segment(pool: Pool, at: Millis, kind: DueKind, segment: u128) -> Self {
        Self { pool, at, kind, id: format!("{segment:032x}") }
    }

    /// The database this marker is about, when it is about one. A segment timer's id is a segment's, never a database's,
    /// although both are 32 hex digits.
    pub fn db(&self) -> Option<Db> {
        if self.kind.is_segment() { return None; }
        uuid::Uuid::try_parse(&self.id).ok().filter(|_| self.id.len() == 32).map(Db)
    }

    pub fn prefix(&self) -> u8 { due_prefix(&self.id) }

    pub fn key(&self) -> String {
        format!("due/{}/{:02x}/{:016}/{}/{}", self.pool, self.prefix(), self.at.max(0), self.kind.as_str(), self.id)
    }

    pub fn parse(key: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a timer key: {key}"));
        let parts: Vec<&str> = key.split('/').collect();
        let ["due", pool, _, at, kind, id] = parts.as_slice() else { return Err(invalid()) };
        let marker = Self {
            pool: Pool::new(*pool),
            at: at.parse().map_err(|_| invalid())?,
            kind: DueKind::parse(kind).ok_or_else(invalid)?,
            id: (*id).to_owned(),
        };
        if marker.key() != key { return Err(invalid()); }
        Ok(marker)
    }
}

/// What a segment timer (`orphan`, `fence`) fences, written into its body when it is armed, before the CAS it covers.
/// An r4 fence addresses a segment by its genesis, and the key names only the segment id: the members are where the
/// runner asks for that genesis, which they return checked against the id (`Log::genesis(id, members)`), and `db` is
/// the database whose head the runner re-reads after the fence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSubject {
    pub db: Db,
    pub members: Vec<SubjectMember>,
}

/// One member of a [`SegmentSubject`]'s segment: the keeper's id (its certificate's UUID, in hex) and its zone, as the
/// genesis names them. It names no key: a keeper's fence replies verify under its cell-CA identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SubjectMemberBody")]
pub struct SubjectMember {
    pub keeper: String,
    pub zone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubjectMemberBody {
    keeper: String,
    zone: String,
    #[serde(default, rename = "key")]
    _legacy_key: Option<String>,
}

impl From<SubjectMemberBody> for SubjectMember {
    fn from(body: SubjectMemberBody) -> Self {
        Self {
            keeper: body.keeper,
            zone: body.zone,
        }
    }
}

/// The body of a timer object (SPEC r4 §5.1). Readers act on the key; the name and the segment subject are the only
/// parts a fired timer reads.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerBody {
    format: u32,
    kind: DueKind,
    armed_by: String,
    /// The name an `unbound` or `fork` timer checks the binding of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    /// The segment an `orphan` or `fence` timer fences.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segment: Option<SegmentSubject>,
}

pub struct DueRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl DueRegisters<'_> {
    /// Arms a timer: a create-only put, durable when this returns. Arming one that exists is success, so every arm
    /// is idempotent and a retry after an unknown outcome is safe.
    pub async fn arm(&self, marker: &DueMarker, armed_by: &str) -> Result<()> {
        self.arm_named(marker, armed_by, None).await
    }

    /// [`DueRegisters::arm`] with the name an `unbound` or `fork` timer checks when it fires, or the parent database a
    /// `fork_edge` timer closes the edge of.
    pub async fn arm_named(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>) -> Result<()> {
        self.arm_body(marker, MarkerBody { format: FORMAT, kind: marker.kind, armed_by: armed_by.to_owned(), name: name.map(str::to_owned), segment: None }).await
    }

    /// [`DueRegisters::arm`] for a segment timer (`orphan`, `fence`), with the subject it fences. The subject is in the
    /// marker's body from its create-only put, so a runner never finds the marker without it.
    pub async fn arm_segment(&self, marker: &DueMarker, armed_by: &str, subject: &SegmentSubject) -> Result<()> {
        if !marker.kind.is_segment() {
            return Err(Anomaly::incorrect("rtdb.directory/due-key", format!("{} is not a segment timer", marker.key())));
        }
        self.arm_body(marker, MarkerBody {
            format: FORMAT, kind: marker.kind, armed_by: armed_by.to_owned(), name: None, segment: Some(subject.clone()),
        }).await
    }

    async fn arm_body(&self, marker: &DueMarker, body: MarkerBody) -> Result<()> {
        component("pool", marker.pool.as_str())?;
        component("timer id", &marker.id)?;
        let bytes = serde_json::to_vec(&body).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
        match self.store.put(&marker.key(), bytes, Expect::Absent).await? {
            Put::Applied(_) | Put::Conflict => Ok(()),
        }
    }

    /// The name a marker was armed with, if it exists and carries one.
    pub async fn marker_name(&self, marker: &DueMarker) -> Result<Option<String>> {
        Ok(self.marker_body(marker).await?.and_then(|body| body.name))
    }

    /// The segment a segment timer was armed with, if it exists and carries one.
    pub async fn marker_segment(&self, marker: &DueMarker) -> Result<Option<SegmentSubject>> {
        Ok(self.marker_body(marker).await?.and_then(|body| body.segment))
    }

    async fn marker_body(&self, marker: &DueMarker) -> Result<Option<MarkerBody>> {
        let Some((bytes, _)) = self.store.get(&marker.key()).await? else { return Ok(None) };
        serde_json::from_slice(&bytes).map(Some).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
    }

    /// Whether a marker exists.
    pub async fn armed(&self, marker: &DueMarker) -> Result<bool> {
        Ok(self.store.get(&marker.key()).await?.is_some())
    }

    /// `pool`'s markers under hashed prefix `prefix` due by `until`, earliest first, at most `limit`.
    pub async fn due(&self, pool: &Pool, prefix: u8, until: Millis, limit: usize) -> Result<Vec<DueMarker>> {
        component("pool", pool.as_str())?;
        let listing = format!("due/{pool}/{prefix:02x}/");
        let mut due = Vec::new();
        for key in self.store.list(&listing, None, limit).await? {
            let marker = DueMarker::parse(&key)?;
            // Keys sort by `at`: the first one not yet due ends the listing.
            if marker.at > until { break; }
            due.push(marker);
        }
        Ok(due)
    }

    /// Every marker about `id` in `pool`, of any kind and time.
    pub async fn markers_of(&self, pool: &Pool, id: &str) -> Result<Vec<DueMarker>> {
        component("pool", pool.as_str())?;
        let listing = format!("due/{pool}/{:02x}/", due_prefix(id));
        let mut found = Vec::new();
        for key in list_all(self.store, &listing).await? {
            let marker = DueMarker::parse(&key)?;
            if marker.id == id { found.push(marker); }
        }
        Ok(found)
    }

    /// Deletes a marker once its work ran, or its subject showed nothing is owed.
    pub async fn clear(&self, marker: &DueMarker) -> Result<()> {
        self.store.delete(&marker.key()).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use super::super::tests::{db, registers};
    use crate::directory::{FileStore, Registers};

    #[test]
    fn a_source_marker_round_trips_as_a_database_timer() {
        let poll = DueMarker::of_db(Pool::new("p"), 9, DueKind::Source, db(3));
        assert!(poll.key().contains("/source/"));
        assert_eq!(DueMarker::parse(&poll.key()).unwrap(), poll);
        assert_eq!(poll.db(), Some(db(3)));
    }

    #[test]
    fn a_pin_expiry_marker_round_trips_as_a_database_timer() {
        let expiry = DueMarker::of_db(Pool::new("p"), 9, DueKind::PinExpiry, db(3));
        assert!(expiry.key().contains("/pin_expiry/"));
        assert_eq!(DueMarker::parse(&expiry.key()).unwrap(), expiry);
        assert_eq!(expiry.db(), Some(db(3)));
    }

    #[test]
    fn a_marker_key_round_trips_and_sorts_by_time_within_its_prefix() {
        let early = DueMarker::of_db(Pool::new("p"), 5, DueKind::Erasure, db(7));
        let late = DueMarker { at: 50, ..early.clone() };
        assert_eq!(DueMarker::parse(&early.key()).unwrap(), early);
        assert_eq!(early.db(), Some(db(7)));
        assert!(early.key() < late.key());
        assert!(early.key().starts_with(&format!("due/p/{:02x}/", early.prefix())));
        let orphan = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Orphan, 0xabc);
        assert_eq!(DueMarker::parse(&orphan.key()).unwrap(), orphan);
        assert_eq!(orphan.db(), None, "a segment id is not a database id");
    }

    #[tokio::test]
    async fn a_segment_timer_carries_its_subject_from_its_create() {
        let registers = registers();
        let fence = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Fence, u128::MAX - 7);
        let subject = SegmentSubject {
            db: db(9),
            members: vec![SubjectMember { keeper: format!("{:x}", 3u128), zone: "a".into() }],
        };
        registers.timers().arm_segment(&fence, "x", &subject).await.unwrap();
        assert_eq!(registers.timers().marker_segment(&fence).await.unwrap(), Some(subject.clone()));
        // Create-only: a second arm keeps the first body.
        registers.timers().arm_segment(&fence, "y", &SegmentSubject { db: db(10), ..subject.clone() }).await.unwrap();
        assert_eq!(registers.timers().marker_segment(&fence).await.unwrap(), Some(subject));
        assert!(registers.timers().arm_segment(&DueMarker::of_db(Pool::new("p"), 5, DueKind::Awake, db(9)), "x", &SegmentSubject {
            db: db(9), members: Vec::new(),
        }).await.is_err());
    }

    #[tokio::test]
    async fn a_segment_timer_reopens_with_legacy_member_keys() {
        let store: Arc<dyn ConditionalStore> = Arc::new(FileStore::in_memory());
        let registers = Registers::new(Arc::clone(&store));
        let fence = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Fence, 7);
        let body = serde_json::json!({
            "format": 1,
            "kind": "fence",
            "armed_by": "x",
            "segment": {
                "db": db(9),
                "members": [{"keeper": "3", "zone": "a", "key": "0a".repeat(32)}],
            },
        });
        let bytes = serde_json::to_vec(&body).unwrap();
        store
            .put(&fence.key(), bytes, Expect::Absent)
            .await
            .unwrap()
            .applied()
            .unwrap();

        let subject = registers.timers().marker_segment(&fence).await.unwrap().unwrap();
        assert_eq!(subject.db, db(9));
        assert_eq!(
            serde_json::to_value(subject.members).unwrap(),
            serde_json::json!([{"keeper": "3", "zone": "a"}]),
        );
        assert!(
            serde_json::from_value::<SubjectMember>(serde_json::json!({
                "keeper": "3",
                "zone": "a",
                "unknown": true,
            }))
            .is_err()
        );
    }

    #[tokio::test]
    async fn timers_are_create_only_idempotent_pool_scoped_and_listed_earliest_first() {
        let registers = registers();
        let pool = Pool::new("p");
        let marker = |at, kind| DueMarker::of_db(pool.clone(), at, kind, db(9));
        registers.timers().arm(&marker(30, DueKind::Erasure), "n").await.unwrap();
        registers.timers().arm(&marker(30, DueKind::Erasure), "n").await.unwrap();
        registers.timers().arm(&marker(10, DueKind::Collect), "n").await.unwrap();
        registers.timers().arm(&marker(90, DueKind::Dispose), "n").await.unwrap();
        let prefix = marker(0, DueKind::Erasure).prefix();
        assert_eq!(registers.timers().due(&pool, prefix, 50, 10).await.unwrap(), vec![marker(10, DueKind::Collect), marker(30, DueKind::Erasure)]);
        assert!(registers.timers().due(&Pool::new("q"), prefix, 100, 10).await.unwrap().is_empty());
        registers.timers().clear(&marker(10, DueKind::Collect)).await.unwrap();
        assert_eq!(registers.timers().markers_of(&pool, &db(9).to_string()).await.unwrap().len(), 2);
    }
}
