//! Pool-scoped due work. A subject register records its exact pending markers, and each bucket has a deadline-ordered
//! queue of invitations to fire them. The subject register owns each marker's payload and current queue location.

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, sync::Arc};

use parking_lot::Mutex;
use rtdb_effects::plan::drive;

use crate::arm_step::{brings_forward, fires_again_now, signals_owed_work};
use crate::attempt_step::{Failing, Tried, Tries, failing_for, tries_after};
use crate::listing_step::{AfterRefusal, KeyNames, key_names};
use crate::meet_step::{Meeting, answers, meeting};
use crate::page_step::{earliest, lists_again, writes_minimum};
use crate::pass_step::{Listed, Place, place_after};
use crate::route_step::{closes_route, takes_by_route};
use crate::wait_step::{brought_back, meant_wait, owed_from, wait_taken_along};
use crate::database_dues::DatabaseDue;
pub use crate::due_kind::DueKind;
use crate::bucket_bits::{ROOT_BITS, child_digit, has_children, has_parent, is_bucket_depth, root_digits};
use crate::due_runner::LocalTimerNotices;
use crate::stray_keys::StrayKeys;
use crate::selected_move::SelectedMove;
use rtdb_cell_records::records::ControlFamily;
use crate::marker_token;
use crate::pacing::pacing_millis;

use rtdb_value::{error::{Anomaly, Result}, ordered_hex::parse_simple_uuid};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use rtdb_store::removable_family;
use rtdb_store::register::{RemovableKey, RemovableTag}};
use rtdb_store::register::{CasOutcome, Db, Expected, Millis, NodeId, Pool, RegisterRead, RegisterStore, Tag, Tagged};
use rtdb_register_schema::register::check_component;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_attachment::timer::{EventTimer, TimerId};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_queue_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_queue_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unindex_run;

async fn read_env<T: DeserializeOwned>(store: &RegisterStore, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    Ok(Some(Tagged { value: decode_envelope(format, &bytes)?, tag }))
}

async fn cas_env<T: Serialize>(
    store: &RegisterStore, expected: Expected<'_>, value: &T, format: u32,
) -> Result<CasOutcome> {
    store.cas(expected, encode_envelope(format, value)?).await
}

const DUE_FORMAT: u32 = 10;
const COLLECTION_PASS_FORMAT: u32 = 1;
const BUCKET_MAP_FORMAT: u32 = 2;
const SUMMARY_FORMAT: u32 = 6;

/// A prefix of the timer's hash, written as one digit per bit ([`crate::bucket_bits`] places a timer in one). A stored one
/// is read only if it is well formed.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DueBucket(String);

impl TryFrom<String> for DueBucket {
    type Error = &'static str;

    fn try_from(digits: String) -> std::result::Result<Self, Self::Error> {
        if is_bucket_depth(digits.len()) && digits.bytes().all(due_step::bucket_digit_valid) {
            Ok(Self(digits))
        } else {
            Err("A due shard is not the binary prefix of a timer hash")
        }
    }
}

impl DueBucket {
    fn parent(&self) -> Option<Self> {
        if !has_parent(self.0.len()) { return None; }
        let mut digits = self.0.clone();
        digits.pop();
        Some(Self(digits))
    }

    pub(crate) fn children(&self) -> Option<[Self; 2]> {
        has_children(self.0.len()).then(|| [Self(format!("{}0", self.0)), Self(format!("{}1", self.0))])
    }

    fn child(&self, marker: &DueMarker) -> Option<Self> {
        let [zero, one] = self.children()?;
        Some(if child_digit(marker.hash(), self.0.len()) == 0 { zero } else { one })
    }

    pub fn roots() -> Vec<Self> { (0..1 << ROOT_BITS).map(|id| Self(format!("{id:04b}"))).collect() }

    pub fn as_str(&self) -> &str { &self.0 }

    pub fn rank_key(&self, pool: &Pool) -> String {
        format!("due/{pool}/queue/{}", self.as_str())
    }
}

#[allow(clippy::indexing_slicing, reason = "The compiler evaluates it, so an index out of bounds fails the build.")]
const _: () = {
    let mut index = 0;
    while index < DueKind::ALL.len() {
        assert!(DueKind::ALL[index] as usize == index);
        index += 1;
    }
    assert!(DueKind::Restore as usize + 1 == DueKind::ALL.len());
};

impl DueKind {
    pub const ALL: [Self; 19] = [
        Self::Awake, Self::Unbound, Self::Fork, Self::ForkStaging, Self::ForkEdge, Self::LateBirth, Self::Dispose, Self::Erasure,
        Self::Collect, Self::Maintenance, Self::IndexExpiry, Self::PinExpiry, Self::RegisterDisposal,
        Self::RowDeadline, Self::RowExpiry, Self::FinishErase, Self::AfterErase, Self::ScopeJob, Self::Restore,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Awake => "awake",
            Self::Unbound => "unbound",
            Self::Fork => "fork",
            Self::ForkStaging => "fork_staging",
            Self::ForkEdge => "fork_edge",
            Self::LateBirth => "late_birth",
            Self::Dispose => "dispose",
            Self::Erasure => "erasure",
            Self::Collect => "collect",
            Self::Maintenance => "maintenance",
            Self::IndexExpiry => "index_expiry",
            Self::PinExpiry => "pin_expiry",
            Self::RegisterDisposal => "register_disposal",
            Self::RowDeadline => "row_deadline",
            Self::RowExpiry => "row_expiry",
            Self::FinishErase => "finish_erase",
            Self::AfterErase => "after_erase",
            Self::ScopeJob => "scope_job",
            Self::Restore => "restore",
        }
    }

    fn parse(text: &str) -> Option<Self> { Self::ALL.into_iter().find(|kind| kind.as_str() == text) }
}

/// One timer's logical identity. The id names a database, with an item's own token after it where its kind has one.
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
    let digest: [u8; 32] = Sha256::digest(id.as_bytes()).into();
    digest[0]
}

impl DueMarker {
    /// A marker about database `db`.
    pub fn of_db(pool: Pool, at: Millis, kind: DueKind, db: Db) -> Self { Self { pool, at, kind, id: db.to_string() } }

    pub fn index_expiry(pool: Pool, db: Db, expiry: &rtdb_domain::typed_tables::IndexStageExpiry) -> Self {
        let token = expiry.stamp.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        Self { pool, at: pacing_millis(expiry.expires_at_micros), kind: DueKind::IndexExpiry, id: format!("{db}.{token}") }
    }

    /// One marker per erase and target database, and per member for the frames an issuer waits on.
    pub fn after_erase(pool: Pool, target: Db, after: &rtdb_attachment::due::AfterErase) -> Self {
        use rtdb_attachment::due::AfterErasePurpose;
        let (at, id) = match &after.purpose {
            AfterErasePurpose::ReviewArchive { .. } => (0, format!("{target}.{:016x}-a", after.position)),
            AfterErasePurpose::RouterRetirement => (0, format!("{target}.{:016x}-r-u-0000000000000000", after.position)),
            AfterErasePurpose::RewriteCondemned { issuer, due, .. } => (
                pacing_millis(due.0), format!("{target}.{:016x}-c-{}", after.position, issuer.simple()),
            ),
            AfterErasePurpose::DestroyFrames { member, due } => (
                pacing_millis(due.0), format!("{target}.{:016x}-l-{}", after.position, member.simple()),
            ),
        };
        Self { pool, at, kind: DueKind::AfterErase, id }
    }

    /// Whether this marker names the decoded follow-up.
    pub fn names_after_erase(&self, target: Db, after: &rtdb_attachment::due::AfterErase) -> bool {
        due_step::armed_is_named_match(
            self.kind == DueKind::AfterErase && after.database == target.0,
            self.id == Self::after_erase(self.pool.clone(), target, after).id,
        )
    }

    /// Whether this is an erase follow-up whose token is one `after_erase` writes ([`marker_token::erase_token`]).
    fn is_after_erase(&self) -> bool {
        self.kind == DueKind::AfterErase
            && self.token().is_some_and(|token| marker_token::erase_token(token.as_bytes()).is_some())
    }

    /// One hold-close invitation per issuer.
    pub fn scope_job(pool: Pool, at: Millis, scope: &rtdb_attachment::due::ScopeJobDue) -> Self {
        let rtdb_attachment::due::ScopeJobDue::HoldFenceClose(rtdb_attachment::due::HoldFenceClose(issuer)) = *scope;
        let id = format!("{}.h0000000000000000-s00000000-{}", Db(issuer), issuer.simple());
        Self { pool, at, kind: DueKind::ScopeJob, id }
    }

    /// Whether this marker and its decoded payload name the same issuer's hold close.
    pub fn names_scope_job(&self, issuer: Db, scope: &rtdb_attachment::due::ScopeJobDue) -> bool {
        let expected = Self::scope_job(self.pool.clone(), self.at, scope);
        self.kind == DueKind::ScopeJob && expected.db() == Some(issuer) && self.id == expected.id
    }

    /// Whether this is a hold-close invitation whose id is one `scope_job` writes ([`marker_token::scope_job_id`]).
    fn is_scope_job(&self) -> bool {
        self.kind == DueKind::ScopeJob && marker_token::scope_job_id(self.id.as_bytes())
    }

    /// The marker is a key of the pool, so it names the deadline by its keyed id and never by its row or its event.
    pub fn of_row_deadline(pool: Pool, db: Db, timer: &EventTimer) -> Self {
        Self { pool, at: pacing_millis(timer.at_micros), kind: DueKind::RowDeadline, id: format!("{db}-{}", timer.id) }
    }

    pub fn row_deadline_subject(&self) -> Option<(Db, TimerId)> {
        if self.kind != DueKind::RowDeadline { return None; }
        let (db, timer) = self.id.split_once('-')?;
        Some((Db(parse_simple_uuid(db)?), TimerId::parse(timer)?))
    }

    /// The database this marker is about, when it is about one.
    pub fn db(&self) -> Option<Db> {
        if self.kind == DueKind::RowDeadline { return self.row_deadline_subject().map(|(db, _)| db); }
        parse_simple_uuid(self.subject()).map(Db)
    }

    pub(crate) fn moving_database(&self) -> Option<Db> {
        if self.kind.follows_database() { self.db() } else { None }
    }

    fn hash(&self) -> u64 {
        let digest: [u8; 32] = Sha256::digest(format!("{}/{}/{}", self.id, self.kind.as_str(), self.at.max(0)).as_bytes()).into();
        let [a, b, c, d, e, f, g, h, ..] = digest;
        u64::from_be_bytes([a, b, c, d, e, f, g, h])
    }

    pub fn prefix(&self) -> DueBucket { DueBucket(format!("{:04b}", root_digits(self.hash()))) }

    /// The id before its first `.` ([`marker_token::token_dot`]), or all of it.
    pub fn subject(&self) -> &str { self.parts().0 }

    /// The id after its first `.` ([`marker_token::token_dot`]), when it has one.
    fn token(&self) -> Option<&str> { self.parts().1 }

    fn parts(&self) -> (&str, Option<&str>) {
        match marker_token::token_dot(self.id.as_bytes()).and_then(|dot| self.id.split_at_checked(dot)) {
            Some((subject, rest)) => (subject, rest.strip_prefix('.')),
            None => (self.id.as_str(), None),
        }
    }

    fn index_key(&self) -> String {
        let at = due_step::due_time_non_negative(self.at);
        match self.token() {
            Some(token) => format!("{at:020}/{}/{token}", self.kind.as_str()),
            None => format!("{at:020}/{}", self.kind.as_str()),
        }
    }

    pub fn key(&self) -> String { format!("due/{}/by-db/{}/{}", self.pool, self.subject(), self.index_key()) }

    /// This marker moved to `at` by [`DueRegisters::retime`]. A kind that is one item per subject keeps its id; any other
    /// takes the successor generation as its token, so a retimed marker never collides with another armed at that instant.
    fn retimed(&self, at: Millis, generation: uuid::Uuid) -> Self {
        let id = if self.kind.keeps_id_when_retimed() {
            self.id.clone()
        } else {
            format!("{}.{}", self.subject(), generation.simple())
        };
        Self { at: at.max(0), id, ..self.clone() }
    }

    fn moved_to(&self, pool: &Pool, deadline: Millis) -> Self {
        let id = if self.kind.keeps_id_when_retimed() { &self.id } else { self.subject() };
        Self { pool: pool.clone(), at: deadline, kind: self.kind, id: id.to_owned() }
    }

    fn from_index(pool: &Pool, subject: &str, key: &str) -> Option<Self> {
        let (at, kind) = key.split_once('/')?;
        let (kind, token) = split_kind_token(kind);
        let id = join_subject_token(subject, token);
        let kind = DueKind::parse(kind)?;
        let marker = Self { pool: pool.clone(), at: parse_millis_opt(at)?, kind, id };
        if marker.kind == DueKind::AfterErase && !marker.is_after_erase() { return None; }
        if marker.kind == DueKind::ScopeJob && !marker.is_scope_job() { return None; }
        validate_indexed_marker(&marker, token).then_some(marker)
    }

    pub fn parse(key: &str) -> Result<Self> {
        let mut parts = key.splitn(5, '/');
        if let (Some("due"), Some(pool), Some("by-db"), Some(id), Some(item)) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
            && let Some(marker) = Self::from_index(&Pool::new(pool), id, item)
            && due_step::work_key_valid(false, marker.key() == key)
        {
            return Ok(marker);
        }
        Err(invalid_key(key))
    }

}

fn parse_millis_opt(text: &str) -> Option<Millis> {
    match text.parse() {
        Ok(value) => Some(value),
        Err(_error) => None,
    }
}

fn split_kind_token(kind: &str) -> (&str, Option<&str>) {
    match kind.split_once('/') {
        Some((kind, token)) => (kind, Some(token)),
        None => (kind, None),
    }
}

fn join_subject_token(subject: &str, token: Option<&str>) -> String {
    match token {
        Some(token) => format!("{subject}.{token}"),
        None => subject.into(),
    }
}

fn kind_tag(kind: DueKind) -> due_step::DueKindTag {
    match kind {
        DueKind::RowDeadline => due_step::DueKindTag::RowDeadline,
        DueKind::AfterErase => due_step::DueKindTag::AfterErase,
        DueKind::ScopeJob => due_step::DueKindTag::ScopeJob,
        DueKind::IndexExpiry => due_step::DueKindTag::IndexExpiry,
        _ => due_step::DueKindTag::Other,
    }
}

fn validate_indexed_marker(marker: &DueMarker, token: Option<&str>) -> bool {
    let tag = kind_tag(marker.kind);
    let has_row = marker.kind == DueKind::RowDeadline && marker.row_deadline_subject().is_some();
    let has_expiry = token.is_some_and(|token| marker_token::hex_token(token.as_bytes(), 64));
    due_step::marker_kind_valid(tag, has_row, marker.is_after_erase(), marker.is_scope_job(), has_expiry)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MarkerBody {
    failures: u8,
    /// When the first failure since the last success was settled.
    failing_since: Option<Millis>,
    /// When the last one of them was settled.
    failed_at: Option<Millis>,
    name: Option<String>,
    deadline: Millis,
    /// How long the item was to wait when its time was set, and `None` while it stands at a deadline.
    waits: Option<Millis>,
    armed_by: String,
    claim: Option<DueClaim>,
}

impl MarkerBody {
    pub(crate) fn new(marker: &DueMarker, armed_by: &str, name: Option<String>) -> Self {
        Self { failures: 0, failing_since: None, failed_at: None, name, deadline: marker.at, waits: None, armed_by: armed_by.into(), claim: None }
    }

    fn tries(&self) -> Tries { Tries { failures: self.failures, first: self.failing_since, last: self.failed_at } }

    /// The body of the item in another pool, where it stands at its deadline and nobody has claimed it.
    fn moved(self, kind: DueKind) -> Self { Self { claim: None, waits: wait_taken_along(self.waits, kind.pays_all_owed()), ..self } }

    /// The body of an item that is armed for a wait from `now`, and not for a deadline.
    pub(crate) fn waiting_from(self, now: Millis) -> Self { Self { waits: Some(meant_wait(now, self.deadline)), ..self } }

    pub(crate) fn name(&self) -> Option<&str> { self.name.as_deref() }

    pub(crate) fn failing_since(&self) -> Option<Millis> { self.failing_since }

    /// The time that the item was armed for, which no claim or back-off moves.
    pub(crate) fn deadline(&self) -> Millis { self.deadline }

    /// Whether the item only waits: no act of it runs or failed.
    pub(crate) fn waits(&self) -> bool { due_step::marker_waits_idle(self.failures, self.claim.is_some()) }
}

/// The claim a fire holds on the invitation it indexed: the node whose [`DueRegisters::retime`] won the claim, and the
/// shard that node fired the claimed generation from, which it owned. A successor indexed by a completed fire (a
/// re-time or a back-off) carries none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueClaim {
    pub node: NodeId,
    pub shard: DueBucket,
    /// Whether an arm of the item met this claim while its act ran. The act may have read what it acts on before that
    /// arm, so [`DueRegisters::settle`] re-times the item to fire again instead of retiring it.
    pub rearmed: bool,
}

/// An armed row deadline and the exact write its register held when it was listed. Every arm writes that register, so
/// [`DueRegisters::clear_listed`] leaves a deadline that was armed again since.
#[derive(Clone, Debug)]
pub struct ListedDeadline {
    pub marker: DueMarker,
    /// The serialized [`EventTimer`] it was armed with.
    pub payload: Option<String>,
    /// The deadline it was armed for: a claimed or backed-off one is indexed under a later time.
    pub deadline: Millis,
    tag: Tag,
}

/// One arm of an unbound timer. Each arm of that kind is a generation of its own, so the clear of this one
/// ([`DueRegisters::clear_armed`]) leaves the timer of a later attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArmedTimer {
    marker: DueMarker,
    generation: uuid::Uuid,
}

/// What a subject index holds for one marker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invitation {
    /// No published invitation: the item was settled, re-timed under another key, or never armed.
    Absent,
    /// A published invitation, and the claim a fire holds on it, if any.
    Armed { claim: Option<DueClaim> },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexedMarker {
    generation: uuid::Uuid,
    shard: DueBucket,
    body: MarkerBody,
}

type MarkerIndex = BTreeMap<String, IndexedMarker>;

impl IndexedMarker {
    /// The work of this entry, which its subject indexes as `marker`.
    fn work(&self, marker: DueMarker) -> DueWork {
        DueWork { marker, shard: self.shard.clone(), generation: self.generation, waits: self.body.waits }
    }
}

/// How a [`DueRegisters::retime`] carries the item's consecutive failure count, and whether its successor is claimed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt<'a> {
    /// The node `by` claims the item to fire it: the count is kept, and the successor records the claim.
    Claim { by: &'a NodeId },
    /// The fire completed and the item recurs: the count restarts, and the time of the first failure is forgotten.
    Succeeded,
    /// The fire failed, or found its precondition not yet met with no time it will be: the count grows by one.
    /// The first one since the last success gives the item the time `now` as its first failure.
    Retry { now: Millis },
    /// The item waits without failing (deferred, or re-routed to the shard's next owner): the count is kept.
    Wait,
    /// The claiming node's act still runs and extends its claim: the count and the claim (its node, shard and re-arm)
    /// are kept.
    Renew,
}

impl Attempt<'_> {
    /// What this attempt does to the failures of the item ([`tries_after`]).
    fn tried(self) -> Tried {
        match self {
            Self::Claim { .. } | Self::Wait | Self::Renew => Tried::Undecided,
            Self::Succeeded => Tried::Succeeded,
            Self::Retry { now } => Tried::Failed { now },
        }
    }

    fn claim(self, from: &DueBucket, held: Option<DueClaim>) -> Option<DueClaim> {
        match self {
            Self::Claim { by } => Some(DueClaim { node: by.clone(), shard: from.clone(), rearmed: false }),
            Self::Renew => held,
            Self::Succeeded | Self::Retry { .. } | Self::Wait => None,
        }
    }
}

/// The successor a [`DueRegisters::retime`] indexed, with what it carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retimed {
    pub work: DueWork,
    pub failures: u8,
    pub failing_since: Option<Millis>,
    /// For how long the item failed, now and at the attempt that failed before.
    pub(crate) failing: Failing,
    /// The time it was armed for, which no claim or back-off moves.
    pub deadline: Millis,
    /// What it was armed with.
    pub payload: Option<String>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DueWork {
    pub marker: DueMarker,
    shard: DueBucket,
    generation: uuid::Uuid,
    /// The wait that its time was set for. It stands in the key, so that a listing shows a time that a wrong clock set.
    waits: Option<Millis>,
}

impl DueWork {
    pub(crate) fn key(&self) -> String {
        let waits = self.waits.map_or_else(String::new, |waits| format!(".{waits}"));
        format!("{}{:020}/{}/{}/{}{waits}", queue_prefix(&self.marker.pool, &self.shard), self.marker.at.max(0),
            self.marker.kind.as_str(), self.marker.id, self.generation.simple())
    }

    /// Whether a wrong clock set its time, or the clock that says `now` is wrong ([`crate::wait_step`]).
    pub(crate) fn stands_ahead(&self, now: Millis, apart: Millis) -> bool {
        crate::wait_step::stands_ahead(self.marker.at, self.waits, now, apart)
    }

    fn removable_key(&self) -> Result<RemovableKey> {
        removable_family!(ControlFamily::DueTimeIndex.declaration()).removable_key(&self.key())
    }

    pub(crate) fn bucket(&self) -> &DueBucket { &self.shard }

    /// The work a time-index key names, or a refusal for any key that is not one this queue writes.
    fn select(pool: &Pool, shard: &DueBucket, key: &str) -> Result<Self> {
        let prefix = queue_prefix(pool, shard);
        let suffix = key.strip_prefix(&prefix).ok_or_else(|| invalid_key(key))?;
        let parts: Vec<_> = suffix.split('/').collect();
        let [time, kind, id, written] = parts.as_slice() else { return Err(invalid_key(key)) };
        let at: Millis = time.parse().map_err(|_| invalid_key(key))?;
        let (generation_text, waits) = match written.split_once('.') {
            Some((generation, waits)) => (generation, Some(waits.parse::<Millis>().map_err(|_| invalid_key(key))?)),
            None => (*written, None),
        };
        let generation = uuid::Uuid::try_parse(generation_text).map_err(|_| invalid_key(key))?;
        let marker = DueMarker::from_index(pool, id, &format!("{time}/{kind}")).ok_or_else(|| invalid_key(key))?;
        let work = Self { marker, shard: shard.clone(), generation, waits };
        // Only the one spelling that the queue writes names it.
        if waits.is_some_and(|waits| waits < 0) || work.key() != key { return Err(invalid_key(key)); }
        Ok(work)
    }
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, format!("Not a timer key: {key}"))
}

/// A key of the time index that this build cannot read, as the due of a newer build has one. It stays where it is, and an
/// operator is told of it.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct StrayKey {
    pub(crate) key: String,
    /// Whether the kind itself is unknown here.
    pub(crate) unknown_kind: bool,
}

impl StrayKey {
    fn of(prefix: &str, key: &str) -> Self {
        Self { key: key.to_owned(), unknown_kind: indexed_kind(prefix, key).is_none_or(|kind| DueKind::parse(kind).is_none()) }
    }
}

/// The time that a key of the time index begins with, under the `prefix` of its shard. A key that names no time counts as due
/// at once, so its shard is never taken for empty.
fn indexed_at(prefix: &str, key: &str) -> Millis {
    key.strip_prefix(prefix).and_then(|rest| rest.split('/').next()).and_then(|time| time.parse::<Millis>().ok())
        .map_or(0, |at| at.max(0))
}

fn indexed_kind<'a>(prefix: &str, key: &'a str) -> Option<&'a str> { key.strip_prefix(prefix)?.split('/').nth(1) }

fn removable_subject(tag: &Tag) -> Result<RemovableTag> {
    removable_family!(ControlFamily::DueItemState.declaration()).removable_tag(tag)
}

fn subject_key(pool: &Pool, id: &str) -> Result<String> {
    Ok(ControlFamily::DueItemState.key(pool.as_str(), &[id])?.into_string())
}

#[allow(clippy::expect_used, reason = "A shard is well formed by its type, and every entry of the queue checks the pool before it names a shard. A name made up here would hide armed work.")]
fn queue_prefix(pool: &Pool, shard: &DueBucket) -> String {
    ControlFamily::DueTimeIndex
        .prefix(pool.as_str(), &[shard.as_str()])
        .expect("validated due pool and shard")
        .into_string()
}

fn bucket_map_key(pool: &Pool) -> Result<String> {
    Ok(ControlFamily::DueBuckets.key(pool.as_str(), &["map"])?.into_string())
}

fn summary_key(pool: &Pool) -> Result<String> {
    Ok(ControlFamily::DueBuckets.key(pool.as_str(), &["summaries"])?.into_string())
}

type Summaries = BTreeMap<DueBucket, DueBucketSummary>;

pub(crate) type RangeRevisions = BTreeMap<DueBucket, u64>;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Split {
    generation: u64,
    merging: bool,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DueBucketMap {
    generation: u64,
    splits: BTreeMap<DueBucket, Split>,
}

impl DueBucketMap {
    fn route(&self, marker: &DueMarker) -> DueBucket {
        let mut shard = marker.prefix();
        while self.splits.get(&shard).is_some_and(|split| !split.merging) {
            let Some(child) = shard.child(marker) else { break };
            shard = child;
        }
        shard
    }

    pub(crate) fn buckets(&self) -> Vec<(DueBucket, bool)> {
        let mut shards = Vec::new();
        let mut remaining = DueBucket::roots();
        while let Some(shard) = remaining.pop() {
            let children = self.splits.contains_key(&shard).then(|| shard.children()).flatten();
            let split = children.is_some();
            if let Some(children) = children { remaining.extend(children); }
            shards.push((shard, split));
        }
        shards
    }

    pub(crate) fn generation(&self, shard: &DueBucket) -> Option<u64> {
        match shard.parent() {
            None => Some(0),
            Some(parent) => self.splits.get(&parent).filter(|split| !split.merging).map(|split| split.generation),
        }
    }
}

pub(super) type DueBucketMaps = Mutex<BTreeMap<Pool, Arc<Tagged<DueBucketMap>>>>;

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DueBucketSummary {
    revision: u64,
    closed_through: Option<u64>,
    next_due: Option<Millis>,
    publishing: BTreeMap<String, Millis>,
}

impl DueBucketSummary {
    fn advance(&mut self) -> Result<()> {
        self.revision = self.revision.checked_add(1)
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::SHARD_GENERATION, "Timer summary revisions exhausted"))?;
        Ok(())
    }

    fn empty(&self) -> bool { due_step::summary_is_empty(self.next_due.is_some(), self.publishing.is_empty()) }

    /// Whether work is due at `now` ([`crate::pacing::summary_due`]). Publishing keys lead with their zero-padded time,
    /// so the first is the earliest invitation.
    fn due(&self, now: Millis) -> bool {
        crate::pacing::summary_due(self.next_due, self.publishing.values().next().copied(), now)
    }
}

/// One armed row deadline the due queue indexes: its database, the time the queue next fires it (milliseconds) and
/// the timer itself. The index of the database resolves its row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArmedRowDeadline {
    pub db: Db,
    pub due_at: Millis,
    pub timer: EventTimer,
}

/// Decides whether a caller may see the armed deadlines of one database.
#[async_trait::async_trait]
pub trait ArmedDueGate: Send {
    async fn admits(&mut self, db: Db) -> Result<bool>;
}

#[cfg(test)]
pub(crate) struct RefusedDatabases(pub(crate) Vec<Db>);

#[cfg(test)]
#[async_trait::async_trait]
impl ArmedDueGate for RefusedDatabases {
    async fn admits(&mut self, db: Db) -> Result<bool> { Ok(!self.0.contains(&db)) }
}

/// Where a page of [`DueRegisters::armed_row_deadlines`] stopped: the shard it was paging and a place in its time index. The
/// place is the key of a deadline that the caller may see, or a time alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArmedDeadlinePosition {
    shard: DueBucket,
    after: String,
}

impl ArmedDeadlinePosition {
    /// The position a client's opaque cursor names: a well-formed shard of `pool`, and the part of a key of that
    /// shard's time index after the index's own prefix.
    pub fn from_parts(pool: &Pool, shard: String, suffix: &str) -> Option<Self> {
        let shard = DueBucket::try_from(shard).ok()?;
        due_queue_w34_step::names_position(suffix.len(), check_component(pool.as_str()).is_ok())
            .then(|| Self { after: format!("{}{suffix}", queue_prefix(pool, &shard)), shard })
    }

    pub fn bucket(&self) -> &DueBucket { &self.shard }

    /// The place, less its shard index's prefix, which [`Self::from_parts`] takes back.
    pub fn suffix(&self, pool: &Pool) -> &str {
        self.after.strip_prefix(&queue_prefix(pool, &self.shard)).unwrap_or(&self.after)
    }
}

/// One page of armed row deadlines, and where the next page resumes when this one stopped early.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArmedDeadlinePage {
    pub deadlines: Vec<ArmedRowDeadline>,
    /// The databases of which an armed deadline cannot be read. The page leaves out those of their deadlines, and only a
    /// database that the caller may see is named.
    pub unjudged: BTreeSet<Db>,
    /// How many keys the page passed that name no database. A sequence of pages may meet one twice.
    pub unnamed: u64,
    pub resume: Option<ArmedDeadlinePosition>,
}

/// The expiry that an unbound timer keeps when a second attempt takes it over: the later one, so neither attempt loses time.
/// The timer's fire refuses one that is no time.
fn later_expiry(held: Option<String>, armed: Option<&str>) -> Option<String> {
    let before = held.as_deref().and_then(parse_millis_opt);
    let now = armed.and_then(parse_millis_opt);
    if due_step::later_expiry_replaces(
        before.is_some(), due_step::effective_wait(before), now.is_some(), due_step::effective_wait(now),
    ) {
        armed.map(str::to_owned)
    } else {
        held
    }
}

/// The item an arm of `marker` (index key `item`, body `body`) finds already indexed by its subject, the marker it is
/// indexed under and its entry: `marker`'s own key; for an id with no token, the key a claim or a back-off re-timed the item
/// to, which keeps the item's kind and the deadline it was armed for under any generation. An arm for now of a kind that
/// [`DueKind::pays_all_owed`] finds any re-timed item of its kind.
fn armed_occurrence(index: &MarkerIndex, marker: &DueMarker, item: &str, body: &MarkerBody) -> Option<(String, DueMarker, IndexedMarker)> {
    if let Some(entry) = index.get(item) {
        return Some((item.to_owned(), marker.clone(), entry.clone()));
    }
    let untokened = marker.id == marker.subject();
    index.iter()
        .filter_map(|(key, entry)| Some((key, entry, DueMarker::from_index(&marker.pool, marker.subject(), key)?)))
        .find(|(_, entry, armed)| {
            let named = matches!(marker.kind, DueKind::ForkStaging | DueKind::ForkEdge | DueKind::LateBirth | DueKind::AfterErase | DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexExpiry | DueKind::RowExpiry);
            armed.kind == marker.kind && answers(
                named && armed.id == marker.id, untokened, entry.body.deadline == body.deadline,
                signals_owed_work(marker.at, body.waits.is_some(), marker.kind.pays_all_owed()), armed.id != armed.subject(),
            )
        })
        .map(|(key, entry, armed)| (key.clone(), armed, entry.clone()))
}

pub struct DueRegisters<'a> {
    pub(super) entropy: &'a dyn logkeeper_effects::Entropy,
    pub(super) store: &'a RegisterStore,
    pub(super) maps: &'a DueBucketMaps,
    pub(super) notices: &'a LocalTimerNotices,
    pub(crate) strays: &'a StrayKeys,
}

pub(crate) const REPAIR_PAGE: usize = 128;

/// A due that a pool still holds of a database that left it.
pub(crate) struct LeftDue {
    pub(crate) due: DatabaseDue,
    marker: DueMarker,
    generation: uuid::Uuid,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArmSchedule {
    Keep,
    Advance,
}

#[derive(Clone, Debug)]
pub(crate) struct DueRepairCursor {
    pub continuation: rtdb_blob::ListContinuation,
    revision: u64,
    earliest: Option<Millis>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueueScan {
    Acquire,
    Repair,
}

#[derive(Debug)]
pub(crate) struct DueRepairPage {
    pub retry_repair: bool,
    pub rescan: bool,
    pub through: Option<DueRepairCursor>,
    pub work: Vec<DueWork>,
    /// The keys of this page that this build cannot read. They stay in the store.
    pub strays: Vec<StrayKey>,
}

/// Pool-local progress through the store's segment demand directory.
/// A continuation may expire. Retry it once before beginning a new traversal.
#[derive(Serialize, Deserialize)]
enum CollectionPosition {
    Start,
    After(rtdb_blob::ListContinuation),
    Retry(rtdb_blob::ListContinuation),
}

pub struct CollectionPass {
    key: String,
    tag: Option<Tag>,
    position: CollectionPosition,
}

impl CollectionPass {
    pub fn after(&self) -> Option<&rtdb_blob::ListContinuation> {
        match &self.position {
            CollectionPosition::Start => None,
            CollectionPosition::After(token) | CollectionPosition::Retry(token) => Some(token),
        }
    }
}

impl DueRegisters<'_> {
    pub async fn collection_pass(&self, pool: &Pool) -> Result<CollectionPass> {
        let key = ControlFamily::DueBuckets.key(pool.as_str(), &["segment-demand"])?.into_string();
        let (position, tag) = match read_env(self.store, &key, COLLECTION_PASS_FORMAT).await? {
            Some(row) => (row.value, Some(row.tag)),
            None => (CollectionPosition::Start, None),
        };
        Ok(CollectionPass { key, tag, position })
    }

    /// A sibling's winning CAS already accounts for this turn. Never retry
    /// a stale advance against its successor, even across a wrap to Start.
    pub async fn finish_collection_pass(
        &self, pass: CollectionPass, listed: Result<Option<rtdb_blob::ListContinuation>>,
    ) -> Result<()> {
        let (answer, next, failure) = classify_listed_result(listed);
        let (place, token) = classify_collection_place(pass.position);
        let position = match (place_after(place, answer), next, token) {
            (None, ..) => return finish_pass_outcome(failure),
            (Some(Place::After), Some(next), _) => CollectionPosition::After(next),
            (Some(Place::Retry), _, Some(token)) => CollectionPosition::Retry(token),
            _ => CollectionPosition::Start,
        };
        let _cas = cas_env(self.store, Expected::at(&pass.key, pass.tag.as_ref())?, &position, COLLECTION_PASS_FORMAT).await?;
        finish_pass_outcome(failure)
    }

    fn next_generation(&self) -> Result<uuid::Uuid> {
        rtdb_effects::entropy::uuid_from(self.entropy).map(uuid::Uuid::from_bytes).map_err(|_| rtdb_value::errors::entropy_failed())
    }

    /// Arms a due of this pool. One that follows its database has another way in, [`DueStore::arm_database_dues`], and is
    /// refused here.
    ///
    /// [`DueStore::arm_database_dues`]: crate::due_store::DueStore::arm_database_dues
    pub async fn arm(&self, marker: &DueMarker, armed_by: &str) -> Result<()> {
        self.arm_named(marker, armed_by, None).await
    }

    pub async fn arm_named(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>) -> Result<()> {
        if marker.kind.follows_database() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY,
                format!("{} follows its database, so its route decides the pool", marker.key())));
        }
        self.arm_in_pool(marker, armed_by, name).await
    }

    /// Arms the timer of one attempt to bear `db`. An attempt that meets the timer of another one takes it over, so that one
    /// does not clear it, and the timer keeps the later of the two expiries. `name` is the expiry of this attempt.
    pub async fn arm_unbound(&self, pool: &Pool, at: Millis, db: Db, armed_by: &str, name: &str) -> Result<ArmedTimer> {
        let marker = DueMarker::of_db(pool.clone(), at, DueKind::Unbound, db);
        let body = MarkerBody::new(&marker, armed_by, Some(name.to_owned()));
        self.arm_indexed(&marker, body, ArmSchedule::Keep, None).await
    }

    /// Clears the timer that `armed` stands for. One that was claimed, re-timed or armed again since stays.
    pub async fn clear_armed(&self, armed: &ArmedTimer) -> Result<()> {
        self.clear_exactly(&armed.marker, armed.generation, Clearing::Clear).await
    }

    /// Writes the invitation in the pool that `marker` names, whoever runs it there.
    pub(crate) async fn arm_in_pool(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>) -> Result<()> {
        self.arm_indexed(marker, MarkerBody::new(marker, armed_by, name.map(str::to_owned)), ArmSchedule::Keep, None).await.map(drop)
    }

    /// The write of [`crate::due_store::DueStore::arm_database_dues`], which reads the route on both sides of it.
    pub(crate) async fn arm_database_due(&self, pool: &Pool, due: &DatabaseDue) -> Result<()> {
        let marker = DueMarker { pool: pool.clone(), ..due.marker.clone() };
        self.arm_indexed(&marker, due.body.clone(), due.schedule, None).await.map(drop)
    }

    /// The due that a fire holds as `claimed`, as its database's pool has to get it. `None` when a renewal moved the claim.
    pub(crate) async fn claimed_due(&self, claimed: &DueMarker) -> Result<Option<DatabaseDue>> {
        Ok(self.entry(claimed).await?.map(|entry| DatabaseDue {
            marker: claimed.moved_to(&claimed.pool, entry.body.deadline),
            body: entry.body.moved(claimed.kind),
            schedule: ArmSchedule::Advance,
        }))
    }

    pub(crate) async fn arm_at_move(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>, guard: &SelectedMove<'_>) -> Result<()> {
        let body = MarkerBody::new(marker, armed_by, name.map(str::to_owned));
        self.arm_indexed(marker, body, ArmSchedule::Keep, Some(guard)).await.map(drop)
    }

    /// Arms `marker` in one CAS of its subject's index, unless the index already holds the item
    /// ([`armed_occurrence`]): the item is then re-enqueued as it stands, and an arm that meets its claim marks the
    /// claim re-armed in that CAS. An arm of a row deadline writes the register even where the item stands, so that a
    /// clear judged before it finds another write ([`Self::clear_listed`]). An ordinary report never changes the scheduled
    /// instant. A scope advance can replace an unclaimed invitation with an earlier one in the same index CAS, and so can an
    /// arm for now that meets a time which an act of its kind asked for: what is owed now is newer than that act. An unbound
    /// timer that nobody claimed gets a new generation at the time it stands at, for [`Self::clear_armed`].
    async fn arm_indexed(
        &self, marker: &DueMarker, body: MarkerBody, schedule: ArmSchedule, guard: Option<&SelectedMove<'_>>,
    ) -> Result<ArmedTimer> {
        let key = subject_key(&marker.pool, marker.subject())?;
        let item = marker.index_key();
        loop {
            let observed = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await?;
            if let Some(guard) = guard {
                guard.check().await?;
            }
            if let Some(index) = &observed
                && let Some(found) = armed_occurrence(&index.value, marker, &item, &body)
            {
                if let Some(armed) = self.arm_existing(index, found, marker, &body, schedule).await? { return Ok(armed); }
                continue;
            }
            let armed = self.insert_arm(&key, observed, item.clone(), marker, &body).await?;
            if let Some(armed) = armed { return Ok(armed); }
        }
    }

    async fn insert_arm(
        &self, key: &str, observed: Option<Tagged<MarkerIndex>>, item: String, marker: &DueMarker, body: &MarkerBody,
    ) -> Result<Option<ArmedTimer>> {
        let topology = self.bucket_map(&marker.pool).await?;
        let shard = topology.as_ref().map_or_else(|| marker.prefix(), |map| map.value.route(marker));
        let entry = IndexedMarker { generation: self.next_generation()?, shard, body: body.clone() };
        let (mut index, tag) = observed.map_or_else(|| (MarkerIndex::new(), None), |index| (index.value, Some(index.tag)));
        index.insert(item, entry.clone());
        if let CasOutcome::Applied(_) = cas_env(self.store, Expected::at(key, tag.as_ref())?, &index, DUE_FORMAT).await? {
            let generation = entry.generation;
            self.enqueue(marker, entry).await?;
            return Ok(Some(ArmedTimer { marker: marker.clone(), generation }));
        }
        Ok(None)
    }

    fn meet_arm(armed: &DueMarker, entry: &mut IndexedMarker, marker: &DueMarker, body: &MarkerBody, schedule: ArmSchedule) -> Meeting {
        // A claimed, waiting or failing item is indexed later than its deadline, and its own turn comes soon.
        // A delayed arm (`DatabaseDue::after`, carrying `body.waits`) also signals new owed work and must
        // bring forward a pass that a prior succeeded act postponed (e.g. for a distant receipt horizon).
        let owes_now = signals_owed_work(marker.at, body.waits.is_some(), marker.kind.pays_all_owed());
        let as_asked = entry.body.deadline == armed.at;
        let forward = brings_forward(schedule == ArmSchedule::Advance, owes_now, as_asked, entry.body.claim.is_some(), marker.at < armed.at);
        let unbound = marker.kind == DueKind::Unbound;
        // An attempt relies on the timer that it meets, so the timer keeps the later expiry, also under a claim.
        let kept = if unbound { later_expiry(entry.body.name.clone(), body.name.as_deref()) } else { entry.body.name.clone() };
        let extends = kept != entry.body.name;
        let marks = due_queue_w34_step::marks_claim(entry.body.claim.as_ref().map(|claim| claim.rearmed));
        let met = meeting(forward, unbound, entry.body.claim.is_some(), marks, extends, marker.kind == DueKind::RowDeadline);
        entry.body.name = kept;
        met
    }

    async fn arm_existing(
        &self, index: &Tagged<MarkerIndex>, found: (String, DueMarker, IndexedMarker),
        marker: &DueMarker, body: &MarkerBody, schedule: ArmSchedule,
    ) -> Result<Option<ArmedTimer>> {
        let (armed_item, armed, mut entry) = found;
        let met = Self::meet_arm(&armed, &mut entry, marker, body, schedule);
        match met {
            Meeting::Forward | Meeting::Renewed => {
                let work = entry.work(armed);
                let held = due_queue_w41_step::Slot { at: work.marker.at, deadline: entry.body.deadline, waits: entry.body.waits };
                let slot = due_queue_w41_step::rescheduled(met == Meeting::Forward, held, marker.at, body.waits);
                let at = slot.at;
                entry.body.deadline = slot.deadline;
                entry.body.waits = slot.waits;
                if let Some(work) = self.replace_occurrence(index.clone(), &work, at, entry.body).await? {
                    return Ok(Some(ArmedTimer { marker: work.marker, generation: work.generation }));
                }
                return Ok(None);
            }
            Meeting::Written => {
                if let Some(claim) = entry.body.claim.as_mut() { claim.rearmed = true; }
                let mut value = index.value.clone();
                value.insert(armed_item, entry.clone());
                if cas_env(self.store, Expected::held(&index.tag), &value, DUE_FORMAT).await?.applied().is_none() {
                    return Ok(None);
                }
            }
            Meeting::Kept => {}
        }
        let generation = entry.generation;
        self.enqueue(&armed, entry).await?;
        Ok(Some(ArmedTimer { marker: armed, generation }))
    }

    async fn enqueue(&self, marker: &DueMarker, mut entry: IndexedMarker) -> Result<Option<DueBucket>> {
        let marker = DueMarker { at: marker.at.max(0), ..marker.clone() };
        loop {
            let work = entry.work(marker.clone());
            if self.announce(&work).await? {
                self.publish(&marker.pool, &entry.shard, &work.key(), marker.at).await?;
                self.notices.emit(work, true);
                return Ok(Some(entry.shard));
            }
            let parent = entry.shard.parent().ok_or_else(|| invalid_key(&work.key()))?;
            let Some(moved) = self.move_index(&work, parent).await? else { return Ok(None); };
            entry = moved;
        }
    }

    /// Records `work`'s invitation in its shard summary's `publishing` set, unless a merge has closed that shard's route.
    /// Once announced, every runner that pages the shard publishes the invitation, so no crash strands it.
    async fn announce(&self, work: &DueWork) -> Result<bool> {
        let key = work.key();
        let topology = self.bucket_map(&work.marker.pool).await?;
        let generation = topology.as_ref().map_or_else(
            || work.shard.parent().is_none().then_some(0), |map| map.value.generation(&work.shard),
        );
        let Some(generation) = generation else { return Ok(false) };
        self.change_summary(&work.marker.pool, &work.shard, |value| {
            if !takes_by_route(value.closed_through, generation) { return false; }
            value.publishing.insert(key.clone(), work.marker.at);
            true
        }).await
    }

    /// A repair may run between announce and the retime CAS. Publishing an unindexed
    /// successor would let a runner discard it as stale before that CAS wins. Fence the
    /// old tag first. A retime always matches an existing subject and tags never recur.
    async fn repair_announcement(&self, pool: &Pool, shard: &DueBucket, key: &str, at: Millis) -> Result<()> {
        let work = DueWork::select(pool, shard, key)?;
        let subject = subject_key(pool, work.marker.subject())?;
        let item = work.marker.index_key();
        if let Some(index) = read_env::<MarkerIndex>(self.store, &subject, DUE_FORMAT).await?
            && !index.value.get(&item).is_some_and(|entry| entry.generation == work.generation)
            && cas_env(self.store, Expected::held(&index.tag), &index.value, DUE_FORMAT).await?.applied().is_none()
        {
            return Err(rtdb_log::log_error(rtdb_log::physical::Refusal::Busy));
        }
        self.publish(pool, shard, key, at).await
    }

    async fn publish(&self, pool: &Pool, shard: &DueBucket, key: &str, at: Millis) -> Result<()> {
        self.store.create(key, encode_envelope(DUE_FORMAT, &())?).await?;
        self.change_summary(pool, shard, |value| {
            if value.publishing.remove(key).is_none() { return false; }
            value.next_due = Some(value.next_due.map_or(at, |prior| prior.min(at)));
            true
        }).await.map(drop)
    }

    async fn summaries(&self, pool: &Pool) -> Result<Option<Tagged<Summaries>>> {
        read_env(self.store, &summary_key(pool)?, SUMMARY_FORMAT).await
    }

    async fn summary(&self, pool: &Pool, shard: &DueBucket) -> Result<Option<DueBucketSummary>> {
        Ok(self.summaries(pool).await?.and_then(|mut observed| observed.value.remove(shard)))
    }

    async fn change_summary(&self, pool: &Pool, shard: &DueBucket, change: impl Fn(&mut DueBucketSummary) -> bool) -> Result<bool> {
        let key = summary_key(pool)?;
        loop {
            let observed = self.summaries(pool).await?;
            let (mut summaries, tag) = observed.map_or_else(|| (Summaries::new(), None), |prior| (prior.value, Some(prior.tag)));
            let value = summaries.entry(shard.clone()).or_default();
            if !change(value) { return Ok(false); }
            value.advance()?;
            if cas_env(self.store, Expected::at(&key, tag.as_ref())?, &summaries, SUMMARY_FORMAT).await?.applied().is_some() {
                return Ok(true);
            }
        }
    }

    pub async fn holds_maintenance_claim(
        &self, pool: &Pool, db: Db, work: &crate::due_runner::MaintenanceWork, node: &NodeId, now: Millis,
    ) -> Result<bool> {
        use crate::due_runner::MaintenanceWork;
        let marker = match work {
            MaintenanceWork::Pass => DueMarker::of_db(pool.clone(), 0, DueKind::Maintenance, db),
            MaintenanceWork::ExpireIndex(expiry) => DueMarker::index_expiry(pool.clone(), db, expiry),
            MaintenanceWork::FinishErase => DueMarker::of_db(pool.clone(), 0, DueKind::FinishErase, db),
            // It comes from the collection of any member and has no due of its own. The root it names is its guard: the
            // writer cuts one root in the place of its newest, and does nothing for another.
            MaintenanceWork::ReplaceDamagedRoot { .. } => return Ok(true),
            // It comes from a collection too. The writer reads what its own root and floor owe, and does no more than that.
            MaintenanceWork::PruneHistory => return Ok(true),
            // The writer only says in its lease what it sent.
            MaintenanceWork::SettleHoldLease => return Ok(true),
            // The writer sweeps what has expired whether or not it is asked.
            MaintenanceWork::RowExpiry => return Ok(true),
        };
        self.holds_job_claim(&marker, node, now).await
    }

    pub async fn holds_job_claim(&self, expected: &DueMarker, node: &NodeId, now: Millis) -> Result<bool> {
        Ok(self.claimed_job(expected, node, now).await?.is_some())
    }

    pub async fn holds_after_erase_claim(
        &self, pool: Pool, issuer: Db, after: &rtdb_attachment::due::AfterErase, node: &NodeId, now: Millis,
    ) -> Result<bool> {
        let marker = DueMarker::after_erase(pool, issuer, after);
        let payload = self.claimed_job(&marker, node, now).await?.and_then(|body| body.name);
        let claimed = payload.and_then(|payload| serde_json::from_str::<rtdb_attachment::due::AfterErase>(&payload).ok());
        Ok(claimed.as_ref() == Some(after))
    }

    async fn claimed_job(&self, expected: &DueMarker, node: &NodeId, now: Millis) -> Result<Option<MarkerBody>> {
        let subject = expected.subject();
        let key = subject_key(&expected.pool, subject)?;
        let Some(index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(None); };
        Ok(index.value.into_iter().find_map(|(key, entry)| {
            claimed_entry_matches(expected, node, now, subject, &key, entry)
        }))
    }

    async fn entry(&self, marker: &DueMarker) -> Result<Option<IndexedMarker>> {
        let key = subject_key(&marker.pool, marker.subject())?;
        let index = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await?;
        Ok(index.and_then(|mut index| index.value.remove(&marker.index_key())))
    }

    /// What the item indexed as `marker` carries, or `None` where no item has that key. A claim that was renewed since has
    /// another key, so an absence says nothing about the item.
    pub(crate) async fn marker_body(&self, marker: &DueMarker) -> Result<Option<MarkerBody>> {
        Ok(self.entry(marker).await?.map(|entry| entry.body))
    }

    pub async fn marker_name(&self, marker: &DueMarker) -> Result<Option<String>> {
        Ok(self.entry(marker).await?.and_then(|entry| entry.body.name))
    }

    /// Reads the body of this exact generation before any queue mutation.
    pub(crate) async fn current_marker_name(&self, work: &DueWork) -> Result<Option<String>> {
        Ok(self.entry(&work.marker).await?
            .filter(|entry| entry.generation == work.generation)
            .and_then(|entry| entry.body.name))
    }

    pub async fn marker_deadline(&self, marker: &DueMarker) -> Result<Millis> {
        Ok(self.entry(marker).await?.map_or(marker.at, |entry| entry.body.deadline))
    }

    pub async fn armed(&self, marker: &DueMarker) -> Result<bool> {
        Ok(matches!(self.invitation(marker).await?, Invitation::Armed { .. }))
    }

    /// Whether `marker` has a published invitation, and the claim a fire holds on it.
    pub async fn invitation(&self, marker: &DueMarker) -> Result<Invitation> {
        let Some(entry) = self.entry(marker).await? else { return Ok(Invitation::Absent) };
        let work = entry.work(marker.clone());
        if self.store.get_tagged(&work.key()).await?.is_none() { return Ok(Invitation::Absent); }
        Ok(Invitation::Armed { claim: entry.body.claim })
    }

    pub(crate) async fn bucket_map(&self, pool: &Pool) -> Result<Option<Arc<Tagged<DueBucketMap>>>> {
        let key = bucket_map_key(pool)?;
        let cached = self.maps.lock().get(pool).cloned();
        let read = match &cached {
            Some(map) => self.store.read_tagged(&map.tag).await?,
            None => self.first_read(&key).await?,
        };
        match read {
            RegisterRead::Missing => Ok(None),
            RegisterRead::Unchanged => Ok(cached),
            RegisterRead::Changed(Tagged { value: bytes, tag }) => {
                let value = decode_envelope(BUCKET_MAP_FORMAT, &bytes)?;
                let updated = Arc::new(Tagged { value, tag });
                self.maps.lock().insert(pool.clone(), Arc::clone(&updated));
                Ok(Some(updated))
            }
        }
    }

    /// The register `key` for a reader that holds no write of it yet.
    async fn first_read(&self, key: &str) -> Result<RegisterRead<bytes::Bytes>> {
        Ok(self.store.get_tagged(key).await?.map_or(RegisterRead::Missing, |(value, tag)| RegisterRead::Changed(Tagged { value, tag })))
    }

    pub async fn buckets(&self, pool: &Pool) -> Result<Vec<(DueBucket, bool)>> {
        let map = self.bucket_map(pool).await?;
        Ok(map.as_ref().map_or_else(|| DueBucketMap::default().buckets(), |map| map.value.buckets()))
    }

    /// One conditional read observes every revision in the pool's durable range directory.
    pub(crate) async fn range_revisions(&self, pool: &Pool, known: Option<&Tag>) -> Result<RegisterRead<RangeRevisions>> {
        let key = summary_key(pool)?;
        let read = match known {
            Some(tag) => self.store.read_tagged(tag.at(&key)?).await?,
            None => self.first_read(&key).await?,
        };
        match read {
            RegisterRead::Missing => Ok(RegisterRead::Missing),
            RegisterRead::Unchanged => Ok(RegisterRead::Unchanged),
            RegisterRead::Changed(Tagged { value: bytes, tag }) => {
                let summaries: Summaries = decode_envelope(SUMMARY_FORMAT, &bytes)?;
                let value = summaries.into_iter().map(|(shard, value)| (shard, value.revision)).collect();
                Ok(RegisterRead::Changed(Tagged { value, tag }))
            }
        }
    }

    /// One page per turn, including on acquisition. Finish the current range even
    /// under revision churn. A new publication behind the cursor needs another pass.
    ///
    /// A key that cannot be read holds nothing else up. The page names it and goes on, and its time counts for the shard's
    /// minimum, so the shard is not merged away over it.
    pub(crate) async fn repair_page(
        &self, pool: &Pool, shard: &DueBucket, cursor: Option<DueRepairCursor>, scan: QueueScan, announcement_after: &mut String,
    ) -> Result<DueRepairPage> {
        check_component(pool.as_str())?;
        let observed = self.summary(pool, shard).await?;
        let Some(value) = observed.filter(|observed| scan == QueueScan::Acquire || !observed.empty()) else {
            return Ok(DueRepairPage { through: None, work: Vec::new(), strays: Vec::new(), rescan: false, retry_repair: false });
        };
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let boundary = announcement_after.clone();
        let suffix = value.publishing.range::<String, _>((Excluded(&boundary), Unbounded));
        let prefix = value.publishing.range::<String, _>((Unbounded, Included(&boundary)));
        let prefix_of_shard = queue_prefix(pool, shard);
        let mut strays = Vec::new();
        let mut retry_repair = false;
        for (key, &at) in suffix.chain(prefix).take(REPAIR_PAGE) {
            announcement_after.clone_from(key);
            if let Err(error) = self.repair_announcement(pool, shard, key, at).await {
                if error.code == rtdb_cell_registers::errors::DUE_KEY {
                    strays.push(StrayKey::of(&prefix_of_shard, key));
                    continue;
                }
                tracing::warn!(code = %error.code, %key, "Due announcement remains unpublished");
                retry_repair = true;
            }
        }
        let revised = cursor.as_ref().is_some_and(|prior| prior.revision != value.revision);
        // An announcement that cannot be read would ask for another listing for ever.
        let rescan = lists_again(value.publishing.len() > REPAIR_PAGE, cursor.is_some(), revised, value.publishing.len() > strays.len());
        // RegisterStore::list sorts the entire provider listing to answer an ordered
        // range. Discovery only nominates work and can take one unordered page.
        let index = rtdb_store::register::Register::<()>::new(self.store.clone(), ControlFamily::DueTimeIndex.declaration());
        let prefix = index.prefix(pool.as_str(), &[shard.as_str()])?;
        let (keys, next) = index.scan_page(&prefix, cursor.as_ref().map(|prior| &prior.continuation), REPAIR_PAGE).await?;
        let revision = cursor.as_ref().map_or(value.revision, |prior| prior.revision);
        let mut first = cursor.and_then(|prior| prior.earliest);
        let mut work = Vec::new();
        for key in &keys {
            let key = key.as_str();
            first = Some(earliest(first, indexed_at(&prefix_of_shard, key)));
            match DueWork::select(pool, shard, key) {
                Ok(due) => work.push(due),
                Err(_) => strays.push(StrayKey::of(&prefix_of_shard, key)),
            }
        }
        let through = next.map(|continuation| DueRepairCursor { continuation, revision, earliest: first });
        if writes_minimum(through.is_none(), revision != value.revision, value.next_due, first) {
            if let Err(error) = self.change_summary(pool, shard, |summary| {
                if !due_step::may_publish_minimum(summary.revision == revision, summary.publishing.len()) { return false; }
                summary.next_due = first;
                true
            }).await {
                tracing::warn!(code = %error.code, "Could not refresh the due minimum");
                retry_repair = true;
            }
        }
        Ok(DueRepairPage { through, work, strays, rescan, retry_repair })
    }

    pub async fn split(&self, pool: &Pool, shard: &DueBucket) -> Result<bool> {
        if shard.children().is_none() { return Ok(false); }
        let key = bucket_map_key(pool)?;
        loop {
            let observed = self.bucket_map(pool).await?;
            let mut map = observed.as_ref().map_or_else(DueBucketMap::default, |map| map.value.clone());
            let split_entry = map.splits.get(shard);
            match due_step::split_precheck(
                split_entry.is_some(),
                split_entry.is_some_and(|split| split.merging),
                map.generation(shard).is_some(),
            ) {
                due_step::SplitCheck::AlreadySplit => return Ok(true),
                due_step::SplitCheck::AlreadyMerging | due_step::SplitCheck::NoGeneration => return Ok(false),
                due_step::SplitCheck::Proceed => {}
            }
            map.generation = map.generation.checked_add(1)
                .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::SHARD_GENERATION, "Timer shard generations exhausted"))?;
            map.splits.insert(shard.clone(), Split { generation: map.generation, merging: false });
            if cas_env(self.store, Expected::at(&key, observed.as_ref().map(|map| &map.tag))?, &map, BUCKET_MAP_FORMAT)
                .await?.applied().is_some()
            {
                self.notices.topology().notify_one();
                return Ok(true);
            }
        }
    }

    pub(crate) async fn merge_if_empty(&self, pool: &Pool, parent: &DueBucket) -> Result<()> {
        let Some(children) = parent.children() else { return Ok(()); };
        let Some(observed) = self.bucket_map(pool).await? else { return Ok(()); };
        let Some(split) = observed.value.splits.get(parent).copied() else { return Ok(()); };
        let mut map = observed.value.clone();
        let Some(tag) = self.ensure_parent_merging(pool, parent, &children, split, &mut map, observed.tag.clone()).await? else {
            return Ok(());
        };
        // Writers with an earlier map can still hold the leaf route until both summaries fence that generation.
        if !self.fence_empty_children(pool, &children, split.generation).await? { return Ok(()); }
        map.splits.remove(parent);
        if cas_env(self.store, Expected::held(&tag), &map, BUCKET_MAP_FORMAT).await?.applied().is_some() {
            self.notices.topology().notify_one();
        }
        Ok(())
    }

    async fn ensure_parent_merging(
        &self, pool: &Pool, parent: &DueBucket, children: &[DueBucket; 2], split: Split, map: &mut DueBucketMap, tag: Tag,
    ) -> Result<Option<Tag>> {
        if split.merging { return Ok(Some(tag)); }
        let summaries = self.summaries(pool).await?;
        if children_block_merge(map, summaries.as_ref(), children) { return Ok(None); }
        map.splits.insert(parent.clone(), Split { merging: true, ..split });
        Ok(cas_env(self.store, Expected::held(&tag), map, BUCKET_MAP_FORMAT).await?.applied())
    }

    async fn fence_empty_children(&self, pool: &Pool, children: &[DueBucket; 2], generation: u64) -> Result<bool> {
        let key = summary_key(pool)?;
        loop {
            let observed = self.summaries(pool).await?;
            let (mut summaries, tag) = observed.map_or_else(|| (Summaries::new(), None), |prior| (prior.value, Some(prior.tag)));
            let mut changed = false;
            for child in children {
                let summary = summaries.entry(child.clone()).or_default();
                if !summary.empty() { return Ok(false); }
                if let Some(closed) = closes_route(summary.closed_through, generation) {
                    summary.closed_through = Some(closed);
                    summary.advance()?;
                    changed = true;
                }
            }
            if !changed || cas_env(self.store, Expected::at(&key, tag.as_ref())?, &summaries, SUMMARY_FORMAT).await?.applied().is_some() {
                return Ok(true);
            }
        }
    }

    pub async fn due(&self, pool: &Pool, shard: &DueBucket, until: Millis, limit: usize) -> Result<Vec<DueWork>> {
        Ok(self.due_batch(pool, shard, until, limit).await?.unwrap_or_default())
    }

    pub(crate) async fn due_batch(&self, pool: &Pool, shard: &DueBucket, until: Millis, limit: usize) -> Result<Option<Vec<DueWork>>> {
        check_component(pool.as_str())?;
        let Some(observed) = self.summary(pool, shard).await? else { return Ok(None); };
        if !observed.due(until) { return Ok(None); }
        for (key, at) in observed.publishing.into_iter().take_while(|(_, at)| *at <= until).take(limit) {
            self.repair_announcement(pool, shard, &key, at).await?;
        }
        let prefix = queue_prefix(pool, shard);
        let mut due = Vec::new();
        let mut after = None;
        while due.len() < limit {
            let remaining = limit - due.len();
            let page = self.store.list(&prefix, after.as_deref(), remaining).await?;
            for key in page.as_slice() {
                let selected = DueWork::select(pool, shard, key)?;
                if due_step::due_entry_past_until(selected.marker.at, until) { return Ok(Some(due)); }
                due.push(selected);
            }
            let Some(last) = page.resume() else { break };
            after = Some(last.clone());
        }
        Ok(Some(due))
    }

    async fn refresh_summary(&self, pool: &Pool, shard: &DueBucket, removed: Millis) -> Result<()> {
        check_component(pool.as_str())?;
        loop {
            let Some(mut observed) = self.summaries(pool).await? else { break; };
            let Some(summary) = observed.value.get_mut(shard) else { break; };
            if due_step::summary_refresh_stops(removed, summary.next_due.is_some(), due_step::effective_wait(summary.next_due)) { break; }
            let next_due = self.first_ready_at(pool, shard).await?;
            if summary.next_due == next_due { break; }
            summary.next_due = next_due;
            summary.advance()?;
            // A concurrent publication can have left an earlier bound, so reread before retrying.
            if cas_env(self.store, Expected::held(&observed.tag), &observed.value, SUMMARY_FORMAT).await?.applied().is_some() {
                break;
            }
        }
        Ok(())
    }

    /// The time of the shard's first time-index entry, also where this build cannot read the rest of it.
    async fn first_ready_at(&self, pool: &Pool, shard: &DueBucket) -> Result<Option<Millis>> {
        let prefix = queue_prefix(pool, shard);
        let keys = self.store.list(&prefix, None, 1).await?;
        Ok(keys.as_slice().first().map(|key| indexed_at(&prefix, key)))
    }

    async fn move_index(&self, work: &DueWork, target: DueBucket) -> Result<Option<IndexedMarker>> {
        let key = subject_key(&work.marker.pool, work.marker.subject())?;
        let item = work.marker.index_key();
        while let Some(mut index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? {
            let Some(entry) = index.value.get_mut(&item).filter(|entry| entry.generation == work.generation) else {
                return Ok(None);
            };
            if entry.shard != work.shard { return Ok(Some(entry.clone())); }
            entry.shard = target.clone();
            let entry = entry.clone();
            if cas_env(self.store, Expected::held(&index.tag), &index.value, DUE_FORMAT).await?.applied().is_some() {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// The earlier invitation stays until the current index location is published, so it can repair an interrupted move.
    pub async fn relocate(&self, work: &DueWork) -> Result<bool> {
        let Some(child) = work.shard.child(&work.marker) else { return Ok(false); };
        let open = self.bucket_map(&work.marker.pool).await?.is_some_and(|map| map.value.generation(&child).is_some());
        if !open { return Ok(false); }
        if let Some(entry) = self.move_index(work, child).await?
            && self.enqueue(&work.marker, entry).await?.as_ref() == Some(&work.shard)
        {
            return Ok(false);
        }
        self.remove_invitation(work).await?;
        Ok(true)
    }

    pub async fn current(&self, work: &DueWork) -> Result<bool> {
        if let Some(entry) = self.entry(&work.marker).await?.filter(|entry| entry.generation == work.generation) {
            if entry.shard == work.shard || self.enqueue(&work.marker, entry).await?.as_ref() == Some(&work.shard) {
                return Ok(true);
            }
        }
        self.remove_invitation(work).await?;
        Ok(false)
    }

    pub async fn markers_of(&self, pool: &Pool, id: &str) -> Result<Vec<DueMarker>> {
        let key = subject_key(pool, id)?;
        let Some(index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(Vec::new()) };
        index.value.keys().map(|item| DueMarker::from_index(pool, id, item).ok_or_else(|| invalid_key(item))).collect()
    }

    /// Every `RowDeadline` marker currently armed for `db` in `pool`, each with the deadline it was armed for: a claimed or
    /// backed-off deadline is indexed under a later time than its own.
    pub async fn row_deadline_markers_of(&self, pool: &Pool, db: Db) -> Result<Vec<(DueMarker, Millis)>> {
        Ok(self.listed_row_deadlines(pool, db).await?.into_iter().map(|listed| (listed.marker, listed.deadline)).collect())
    }

    /// [`Self::row_deadline_markers_of`], each with what [`Self::clear_listed`] compares.
    pub async fn listed_row_deadlines(&self, pool: &Pool, db: Db) -> Result<Vec<ListedDeadline>> {
        let root_prefix = ControlFamily::DueItemState.prefix(pool.as_str(), &[])?.into_string();
        let prefix = format!("{root_prefix}{db}-");
        const PAGE: usize = 256;
        let mut after = None;
        let mut markers = Vec::new();
        loop {
            let page = self.store.list(&prefix, after.as_deref(), PAGE).await?;
            for key in page.as_slice() {
                let Some(subject) = key.strip_prefix(&root_prefix) else { continue; };
                markers.extend(self.listed_deadlines_under(pool, subject).await?);
            }
            let Some(last) = page.resume() else { return Ok(markers) };
            after = Some(last.clone());
        }
    }

    /// The row deadlines armed under the id `subject`.
    pub(crate) async fn listed_deadlines_under(&self, pool: &Pool, subject: &str) -> Result<Vec<ListedDeadline>> {
        let Some(index) = read_env::<MarkerIndex>(self.store, &subject_key(pool, subject)?, DUE_FORMAT).await? else { return Ok(Vec::new()) };
        let mut listed = Vec::new();
        for (item, entry) in index.value {
            let marker = DueMarker::from_index(pool, subject, &item).ok_or_else(|| invalid_key(&item))?;
            if marker.kind == DueKind::RowDeadline {
                listed.push(ListedDeadline { marker, payload: entry.body.name, deadline: entry.body.deadline, tag: index.tag.clone() });
            }
        }
        Ok(listed)
    }

    /// One page of `pool`'s armed row deadlines whose due time in the queue lies in `window` (milliseconds, inclusive)
    /// and that `select` admits, read from each shard's time index (`DueTimeIndex`) and the subject's payload.
    ///
    /// Shards are paged in name order and each from the window's start, so a page reads one list per shard it reaches,
    /// stops at the window's end, and examines at most `scan` index keys and returns at most `limit` deadlines; a page
    /// that stops early names where the next one resumes. A key is listed only while its subject still indexes that
    /// generation at that shard, so a retired invitation or the earlier copy of a relocated one is never listed.
    ///
    /// `admits` is the caller's authority. A deadline that it refuses takes no place among `limit` and gives no name to a
    /// position, and neither does a due of another kind. Where the budget ends at one of those, the position is its time
    /// alone. A page that would then stop where it began goes on past `scan` to the end of that one millisecond.
    /// A key that names no database ends no page. The page counts it, and an operator is told of it.
    /// A page sequence is no snapshot: a deadline armed, fired, moved or re-sharded while it runs may be listed twice or
    /// not at all, so a reader polls.
    pub async fn armed_row_deadlines(
        &self, pool: &Pool, window: (Millis, Millis), resume: Option<&ArmedDeadlinePosition>, limit: usize, scan: usize,
        mut admits: impl ArmedDueGate, select: impl Fn(Db, &EventTimer) -> bool,
    ) -> Result<ArmedDeadlinePage> {
        check_component(pool.as_str())?;
        let (from, through) = (window.0.max(0), window.1);
        let mut shards: Vec<DueBucket> = self.buckets(pool).await?.into_iter().map(|(shard, _)| shard).collect();
        shards.sort();
        let mut deadlines = Vec::new();
        let mut unjudged = BTreeSet::new();
        let mut unnamed = 0u64;
        let mut examined = 0usize;
        for shard in shards.into_iter().filter(|shard| resume.is_none_or(|resume| *shard >= resume.shard)) {
            let prefix = queue_prefix(pool, &shard);
            let resumed = resume.filter(|resume| resume.shard == shard).map(|resume| resume.after.clone());
            let mut after = resumed.clone().unwrap_or_else(|| format!("{prefix}{from:020}"));
            // `after` walks the index. `told` is the furthest place that names nothing the caller may not see.
            let mut told = after.clone();
            'shard: loop {
                let named = resumed.as_ref().is_none_or(|start| told > *start);
                let request = crate::scan_step::next_request(scan, examined, REPAIR_PAGE, named);
                if request == 0 {
                    return Ok(ArmedDeadlinePage { deadlines, unjudged, unnamed, resume: Some(ArmedDeadlinePosition { shard, after: told }) });
                }
                let page = self.store.list(&prefix, Some(&after), request).await?;
                let complete = page.is_last();
                for key in page.into_items() {
                    examined += 1;
                    let at = indexed_at(&prefix, &key);
                    if at > through { break 'shard; }
                    let selected = DueWork::select(pool, &shard, &key).ok();
                    let other_kind = indexed_kind(&prefix, &key).is_some_and(|kind| kind != DueKind::RowDeadline.as_str());
                    let named = key_names(selected.is_some(), other_kind);
                    let Some(work) = selected else {
                        // The page passes the key and counts it, so that it does not call itself complete over a row deadline.
                        if let KeyNames::Nothing = named {
                            unnamed += 1;
                            self.strays.tell("due queue", &key);
                        }
                        after = key;
                        told = told.max(format!("{prefix}{at:020}"));
                        continue;
                    };
                    after = key;
                    told = told.max(format!("{prefix}{:020}", work.marker.at.max(0)));
                    if work.marker.kind != DueKind::RowDeadline { continue; }
                    let Some((db, id)) = work.marker.row_deadline_subject() else { continue };
                    if !admits.admits(db).await? { continue; }
                    told.clone_from(&after);
                    let entry = match self.entry(&work.marker).await {
                        Err(error) if matches!(crate::fired_dues::after_error(&error, 0, 0), AfterRefusal::Names { .. }) => {
                            tracing::warn!(database = %db, code = %error.code.name, "An armed deadline of a database cannot be read");
                            unjudged.insert(db);
                            continue;
                        }
                        entry => entry?,
                    };
                    let Some(entry) = entry else { continue };
                    if !due_step::current_deadline(entry.generation == work.generation, entry.shard == work.shard) { continue; }
                    // A deadline that stands and does not say its timer is left out by name.
                    let timer = entry.body.name.and_then(|payload| serde_json::from_str::<EventTimer>(&payload).ok());
                    let Some(timer) = timer.filter(|timer| timer.id == id) else {
                        unjudged.insert(db);
                        continue;
                    };
                    if !select(db, &timer) { continue; }
                    deadlines.push(ArmedRowDeadline { db, due_at: work.marker.at, timer });
                    if deadlines.len() >= limit {
                        return Ok(ArmedDeadlinePage { deadlines, unjudged, unnamed, resume: Some(ArmedDeadlinePosition { shard, after: told }) });
                    }
                }
                if complete { break; }
            }
        }
        Ok(ArmedDeadlinePage { deadlines, unjudged, unnamed, resume: None })
    }

    /// The dues of `db`'s own subject that `pool` still holds, with the generation of each: what follows the database and is
    /// not a row deadline. A claim is a node's of that pool, and its fire ends nothing elsewhere.
    pub(crate) async fn left_dues(&self, pool: &Pool, db: Db) -> Result<Vec<LeftDue>> {
        let subject = db.to_string();
        let key = subject_key(pool, &subject)?;
        let Some(index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(Vec::new()) };
        let mut left = Vec::new();
        for (item, entry) in index.value {
            let marker = DueMarker::from_index(pool, &subject, &item).ok_or_else(|| invalid_key(&key))?;
            if marker.moving_database() != Some(db) { continue; }
            let due = DatabaseDue {
                marker: marker.moved_to(pool, entry.body.deadline),
                body: entry.body.moved(marker.kind),
                schedule: ArmSchedule::Advance,
            };
            left.push(LeftDue { due, marker, generation: entry.generation });
        }
        Ok(left)
    }

    /// Removes the dues that `listed` names, each only at the generation that was read. No later arm uses one again.
    pub(crate) async fn clear_left(&self, listed: &[LeftDue]) -> Result<()> {
        for LeftDue { marker, generation, .. } in listed {
            if let Cleared::Removed(shard) = self.clear_generation(marker, *generation, Clearing::Dispose).await? {
                self.refresh_summary(&marker.pool, &shard, marker.at.max(0)).await?;
            }
        }
        Ok(())
    }

    /// Removes the row deadlines of a moved database from the pool that it left. The adopted head names every one that
    /// stands, and its adoption armed those in the destination, so these are only copies.
    pub(crate) async fn retire_moved_deadlines(&self, guard: &SelectedMove<'_>) -> Result<()> {
        let (from, db) = (guard.source(), guard.database());
        let root = ControlFamily::DueItemState.prefix(from.as_str(), &[])?.into_string();
        let prefix = format!("{root}{db}-");
        let mut after = None;
        loop {
            let page = self.store.list(&prefix, after.as_deref(), REPAIR_PAGE).await?;
            for key in page.as_slice() {
                let subject = key.strip_prefix(&root).ok_or_else(|| invalid_key(key))?;
                self.retire_moved_subject(from, db, subject, guard).await?;
            }
            let Some(last) = page.resume() else { return Ok(()) };
            after = Some(last.clone());
        }
    }

    async fn retire_moved_subject(&self, from: &Pool, db: Db, subject: &str, guard: &SelectedMove<'_>) -> Result<()> {
        let register = subject_key(from, subject)?;
        while let Some(index) = read_env::<MarkerIndex>(self.store, &register, DUE_FORMAT).await? {
            if !self.retire_moved_subject_pass(from, db, subject, &register, index.value, guard).await? {
                break;
            }
        }
        Ok(())
    }

    async fn retire_moved_subject_pass(
        &self, from: &Pool, db: Db, subject: &str, register: &str, entries: MarkerIndex, guard: &SelectedMove<'_>,
    ) -> Result<bool> {
        let mut found = false;
        for (item, entry) in entries {
            let marker = DueMarker::from_index(from, subject, &item).ok_or_else(|| invalid_key(register))?;
            if marker.moving_database() != Some(db) { continue; }
            found = true;
            guard.check().await?;
            if let Cleared::Removed(shard) = self.clear_generation(&marker, entry.generation, Clearing::Dispose).await? {
                self.refresh_summary(from, &shard, marker.at.max(0)).await?;
            }
        }
        Ok(found)
    }

    /// Retires `work`'s generation and indexes its successor at `at` under a fresh generation, in one CAS of the
    /// subject's index; `None`, acting on nothing, when `work`'s generation is no longer indexed.
    ///
    /// This is how a fire claims its invitation: only the CAS winner holds the successor, so one generation is fired at most
    /// once. The successor is announced in its shard summary before that CAS and published after it, so a crash at any
    /// step leaves it to whichever runner pages the shard next, and the item is never without an invitation. An
    /// announcement whose CAS is lost names no indexed generation: it is withdrawn, or [`Self::current`] removes it.
    ///
    /// `now` is the clock that `at` was reckoned from. The item keeps the wait between them, for a reader with another clock.
    pub async fn retime(&self, work: &DueWork, now: Millis, at: Millis, attempt: Attempt<'_>) -> Result<Option<Retimed>> {
        self.retime_occurrence(work, now, at, attempt, false).await
    }

    /// Ends a fire's claim. A scoped job or a maintenance pass that an arm met during the claim is eligible again at once, and
    /// so is a collection whose act names a later time: it read before that arm.
    pub(crate) async fn retime_fire(&self, work: &DueWork, now: Millis, at: Millis, attempt: Attempt<'_>) -> Result<Option<Retimed>> {
        self.retime_occurrence(work, now, at, attempt, true).await
    }

    /// Lets an item that stands further ahead than its whole wait begin that wait at `now` ([`crate::wait_step`]). It keeps its
    /// failures and its claim. `None` when `work`'s generation is no longer indexed.
    pub(crate) async fn bring_back(&self, work: &DueWork, now: Millis) -> Result<Option<DueWork>> {
        let key = subject_key(&work.marker.pool, work.marker.subject())?;
        let item = work.marker.index_key();
        loop {
            let Some(index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(None) };
            let Some((at, body)) = brought_back_body(&index.value, &item, work, now) else { return Ok(None) };
            if let Some(back) = self.replace_occurrence(index, work, at, body).await? { return Ok(Some(back)); }
        }
    }

    async fn retime_occurrence(&self, work: &DueWork, now: Millis, at: Millis, attempt: Attempt<'_>, ends: bool) -> Result<Option<Retimed>> {
        let key = subject_key(&work.marker.pool, work.marker.subject())?;
        let item = work.marker.index_key();
        loop {
            let Some(index) = read_env::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(None) };
            let Some(entry) = index.value.get(&item).filter(|entry| entry.generation == work.generation) else {
                return Ok(None);
            };
            let (at, mut body, failing) = Self::retimed_body(work, entry, attempt, ends, now, at);
            Self::advance_archive(work, attempt, &mut body)?;
            let (failures, failing_since, deadline, payload) = (body.failures, body.failing_since, body.deadline, body.name.clone());
            if let Some(successor) = self.replace_occurrence(index, work, at, body).await? {
                return Ok(Some(Retimed { work: successor, failures, failing_since, failing, deadline, payload }));
            }
        }
    }

    fn retimed_body(
        work: &DueWork, entry: &IndexedMarker, attempt: Attempt<'_>, ends: bool, now: Millis, at: Millis,
    ) -> (Millis, MarkerBody, Failing) {
        let every_end = matches!(work.marker.kind, DueKind::ScopeJob | DueKind::Maintenance);
        let rearmed = entry.body.claim.as_ref().is_some_and(|claim| claim.rearmed);
        let again = fires_again_now(every_end, attempt == Attempt::Succeeded, work.marker.kind.pays_all_owed(), rearmed);
        let at = due_step::retime_target_instant(ends, again, now, at);
        let prior = entry.body.tries();
        let tries = tries_after(prior, attempt.tried());
        let Tries { failures, first: failing_since, last: failed_at } = tries;
        let claim = attempt.claim(&work.shard, entry.body.claim.clone());
        let mut body = MarkerBody { failures, failing_since, failed_at, claim, waits: Some(meant_wait(now, at)), ..entry.body.clone() };
        if due_step::retime_updates_deadline(attempt == Attempt::Succeeded, work.marker.kind.pays_all_owed()) {
            body.deadline = due_step::due_time_non_negative(at);
        }
        (at, body, failing_for(prior, tries))
    }

    fn advance_archive(work: &DueWork, attempt: Attempt<'_>, body: &mut MarkerBody) -> Result<()> {
        // The winning CAS advances the visit before any slow work. Renewals,
        // re-arms, moves and backoff carry that same turn with the occurrence.
        if due_step::advances_archive_turn(matches!(attempt, Attempt::Claim { .. }), work.marker.kind == DueKind::AfterErase, work.marker.id.ends_with("-a")) {
            let invalid = || invalid_key(&work.key());
            let mut after: rtdb_attachment::due::AfterErase = serde_json::from_str(body.name.as_deref().ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
            if !work.marker.names_after_erase(work.marker.db().ok_or_else(invalid)?, &after) {
                return Err(invalid());
            }
            let rtdb_attachment::due::AfterErasePurpose::ReviewArchive { turn } = &mut after.purpose else { return Err(invalid()) };
            *turn = turn.wrapping_add(1);
            body.name = Some(serde_json::to_string(&after).map_err(|_| invalid())?);
        }
        Ok(())
    }

    async fn replace_occurrence(&self, mut index: Tagged<MarkerIndex>, work: &DueWork, at: Millis, body: MarkerBody) -> Result<Option<DueWork>> {
        let pool = &work.marker.pool;
        let generation = self.next_generation()?;
        let later = work.marker.retimed(at, generation);
        let topology = self.bucket_map(pool).await?;
        let shard = topology.as_ref().map_or_else(|| later.prefix(), |map| map.value.route(&later));
        let successor = DueWork { marker: later.clone(), shard: shard.clone(), generation, waits: body.waits };
        if !self.announce(&successor).await? { return Ok(None); }
        index.value.remove(&work.marker.index_key());
        index.value.insert(later.index_key(), IndexedMarker { generation, shard, body });
        if cas_env(self.store, Expected::held(&index.tag), &index.value, DUE_FORMAT).await?.applied().is_some() {
            self.publish(pool, &successor.shard, &successor.key(), later.at).await?;
            self.notices.emit(successor.clone(), true);
            self.remove_invitation(work).await?;
            return Ok(Some(successor));
        }
        let announced = successor.key();
        self.change_summary(pool, &successor.shard, |value| value.publishing.remove(&announced).is_some()).await?;
        Ok(None)
    }

    /// Retires `work`'s generation once its fire completed. When an arm met the claim while the act ran
    /// ([`DueClaim::rearmed`]), the CAS that would retire the generation finds it, and the item is re-timed to `now`
    /// instead, so what the arm reported is acted on and never lost to a settle of an act that read before it.
    pub async fn settle(&self, work: &DueWork, now: Millis) -> Result<()> {
        if let Cleared::Rearmed = self.clear_generation(&work.marker, work.generation, Clearing::Settle).await? {
            self.retime(work, now, now, Attempt::Succeeded).await?;
        }
        Ok(())
    }

    pub async fn clear(&self, marker: &DueMarker) -> Result<()> {
        self.clear_marker(marker, false).await
    }

    pub async fn clear_disposed(&self, marker: &DueMarker) -> Result<()> {
        self.clear_marker(marker, true).await
    }

    /// Clears a row deadline whose register still holds the write it was listed at, and answers whether it is gone.
    /// `false`: it was armed, claimed or re-timed since, so what the caller judged of it no longer holds.
    ///
    /// A caller lists, then finds a head that does not name the deadline, and either moves that head or knows that no
    /// publication had armed the deadline over it. A later publication then arms it after the listing, and that arm is
    /// another write. So no deadline a head names loses its timer here, in whatever order the two run and wherever one
    /// stops (`RTDB.Erase.DeadlineTimers.a_named_deadline_has_a_timer`).
    pub async fn clear_listed(&self, listed: &ListedDeadline) -> Result<bool> {
        let marker = &listed.marker;
        match self.unindex(marker, Wanted::Listed(&listed.tag)).await? {
            Some(Cleared::Gone) => Ok(true),
            None | Some(Cleared::Rearmed) => Ok(false),
            Some(Cleared::Removed(shard)) => {
                if shard.parent().is_some() { self.refresh_summary(&marker.pool, &shard, marker.at.max(0)).await?; }
                Ok(true)
            }
        }
    }

    async fn clear_marker(&self, marker: &DueMarker, disposing: bool) -> Result<()> {
        let clearing = if disposing { Clearing::Dispose } else { Clearing::Clear };
        match self.entry(marker).await? {
            Some(entry) => self.clear_exactly(marker, entry.generation, clearing).await,
            None => Ok(()),
        }
    }

    async fn clear_exactly(&self, marker: &DueMarker, generation: uuid::Uuid, clearing: Clearing) -> Result<()> {
        if let Cleared::Removed(shard) = self.clear_generation(marker, generation, clearing).await?
            && due_step::clear_refreshes_summary(clearing == Clearing::Dispose, shard.parent().is_some())
        {
            self.refresh_summary(&marker.pool, &shard, due_step::due_time_non_negative(marker.at)).await?;
        }
        Ok(())
    }

    async fn remove_invitation(&self, work: &DueWork) -> Result<()> {
        self.store.delete(&work.removable_key()?).await?;
        self.notices.emit(work.clone(), false);
        Ok(())
    }

    async fn clear_generation(&self, marker: &DueMarker, generation: uuid::Uuid, clearing: Clearing) -> Result<Cleared> {
        loop {
            if let Some(cleared) = self.unindex(marker, Wanted::Generation(generation, clearing)).await? { return Ok(cleared); }
        }
    }

    /// One attempt to take `marker` off its subject's index ([`unindex_run`]). `None`: somebody else changed the index after it
    /// was read.
    async fn unindex(&self, marker: &DueMarker, wanted: Wanted<'_>) -> Result<Option<Cleared>> {
        let disposing = matches!(wanted, Wanted::Generation(_, Clearing::Dispose));
        let key = &subject_key(&marker.pool, marker.subject())?;
        let port = |act| async move {
            let told = match self.unindex_act(marker, wanted, key, act).await {
                Ok(told) => told,
                Err(error) => unindex_run::Told::Failed(error),
            };
            Ok::<_, Infallible>(told)
        };
        let Ok(end) = drive(unindex_run::begin(disposing), port).await;
        finish_unindex_end(end, key)
    }

    /// Carries out one act of [`unindex_run`] on the index at `key`. An error says nothing of whether a write landed.
    async fn unindex_act(
        &self, marker: &DueMarker, wanted: Wanted<'_>, key: &str, act: unindex_run::Act<(Tagged<MarkerIndex>, DueWork), DueWork>,
    ) -> Result<unindex_run::Told<(Tagged<MarkerIndex>, DueWork), DueWork, Anomaly>> {
        use unindex_run::{Act, Told};
        Ok(match act {
            Act::Read => self.unindex_read(marker, wanted, key).await?,
            // Disposal has its own durable work item. The index stays until it can no longer strand this invitation.
            Act::Uninvite((index, work)) => self.unindex_uninvite(marker, index, work).await?,
            Act::Store((index, work)) => self.unindex_store(index, work).await?,
            Act::Clean(work) => {
                self.remove_invitation(&work).await?;
                Told::Cleaned(work)
            }
        })
    }

    async fn unindex_read(
        &self, marker: &DueMarker, wanted: Wanted<'_>, key: &str,
    ) -> Result<unindex_run::Told<(Tagged<MarkerIndex>, DueWork), DueWork, Anomaly>> {
        use unindex_run::Told;
        let Some(mut index) = read_env::<MarkerIndex>(self.store, key, DUE_FORMAT).await? else { return Ok(Told::Gone) };
        if let Wanted::Listed(tag) = wanted && index.tag != *tag { return Ok(Told::Rearmed); }
        let Some(entry) = index.value.remove(&marker.index_key()) else { return Ok(Told::Gone) };
        Self::unindex_entry(marker, wanted, index, entry)
    }

    /// What `wanted` says of `entry`, which was taken out of `index`.
    fn unindex_entry(
        marker: &DueMarker, wanted: Wanted<'_>, index: Tagged<MarkerIndex>, entry: IndexedMarker,
    ) -> Result<unindex_run::Told<(Tagged<MarkerIndex>, DueWork), DueWork, Anomaly>> {
        use unindex_run::Told;
        if let Wanted::Generation(generation, clearing) = wanted {
            if entry.generation != generation { return Ok(Told::Gone); }
            if clearing == Clearing::Settle && entry.body.claim.as_ref().is_some_and(|claim| claim.rearmed) {
                return Ok(Told::Rearmed);
            }
        }
        let work = entry.work(marker.clone());
        Ok(Told::Entry((index, work)))
    }

    async fn unindex_uninvite(
        &self, marker: &DueMarker, index: Tagged<MarkerIndex>, work: DueWork,
    ) -> Result<unindex_run::Told<(Tagged<MarkerIndex>, DueWork), DueWork, Anomaly>> {
        let invitation = work.key();
        self.change_summary(&marker.pool, &work.shard, |summary| {
            summary.publishing.remove(&invitation).is_some()
        }).await?;
        self.remove_invitation(&work).await?;
        Ok(unindex_run::Told::Uninvited((index, work)))
    }

    async fn unindex_store(
        &self, index: Tagged<MarkerIndex>, work: DueWork,
    ) -> Result<unindex_run::Told<(Tagged<MarkerIndex>, DueWork), DueWork, Anomaly>> {
        let stored = match due_step::unindex_store_action(index.value.is_empty()) {
            due_step::UnindexStoreAction::DeleteSubject => {
                self.store.delete_tagged(&removable_subject(&index.tag)?).await?.is_absent()
            }
            due_step::UnindexStoreAction::CasUpdate => {
                cas_env(self.store, Expected::held(&index.tag), &index.value, DUE_FORMAT).await?.applied().is_some()
            }
        };
        Ok(if stored { unindex_run::Told::Stored(work) } else { unindex_run::Told::Moved })
    }
}

fn classify_listed_result(
    listed: Result<Option<rtdb_blob::ListContinuation>>,
) -> (Listed, Option<rtdb_blob::ListContinuation>, Option<Anomaly>) {
    match listed {
        Ok(Some(next)) => (Listed::More, Some(next), None),
        Ok(None) => (Listed::Ended, None, None),
        Err(error) => (Listed::Failed, None, Some(error)),
    }
}

fn classify_collection_place(position: CollectionPosition) -> (Place, Option<rtdb_blob::ListContinuation>) {
    match position {
        CollectionPosition::Start => (Place::Start, None),
        CollectionPosition::After(token) => (Place::After, Some(token)),
        CollectionPosition::Retry(token) => (Place::Retry, Some(token)),
    }
}

fn finish_pass_outcome(failure: Option<Anomaly>) -> Result<()> {
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn claimed_entry_matches(
    expected: &DueMarker, node: &NodeId, now: Millis, subject: &str, key: &str, entry: IndexedMarker,
) -> Option<MarkerBody> {
    let same_node = entry.body.claim.as_ref().is_some_and(|claim| claim.node == *node);
    let marker = DueMarker::from_index(&expected.pool, subject, key)?;
    due_step::claimed_job_matches(same_node, marker.kind == expected.kind, marker.id == expected.id, now, marker.at)
        .then_some(entry.body)
}

fn children_block_merge(map: &DueBucketMap, summaries: Option<&Tagged<Summaries>>, children: &[DueBucket; 2]) -> bool {
    children.iter().any(|child| {
        let child_non_empty = summaries.and_then(|held| held.value.get(child)).is_some_and(|prior| !prior.empty());
        due_step::merge_child_blocked(map.splits.contains_key(child), child_non_empty)
    })
}

fn brought_back_body(index: &MarkerIndex, item: &str, work: &DueWork, now: Millis) -> Option<(Millis, MarkerBody)> {
    let entry = index.get(item).filter(|entry| entry.generation == work.generation)?;
    let mut body = entry.body.clone();
    let at = brought_back(work.marker.at, now, due_step::effective_wait(body.waits), body.deadline);
    body.waits = Some(meant_wait(now, at));
    body.deadline = owed_from(body.deadline, at, work.marker.kind.pays_all_owed());
    Some((at, body))
}

fn finish_unindex_end(end: unindex_run::End<DueWork, Anomaly>, key: &str) -> Result<Option<Cleared>> {
    match end {
        Ok(unindex_run::Cleared::Gone) => Ok(Some(Cleared::Gone)),
        Ok(unindex_run::Cleared::Rearmed) => Ok(Some(Cleared::Rearmed)),
        Ok(unindex_run::Cleared::Removed(work)) => Ok(Some(Cleared::Removed(work.shard))),
        Err(unindex_run::Unfinished::Moved) => Ok(None),
        Err(unindex_run::Unfinished::Failed(error)) => Err(error),
        Err(unindex_run::Unfinished::Mismatch) => Err(invalid_key(key)),
    }
}

/// Which write of a marker is taken off the index.
#[derive(Clone, Copy)]
enum Wanted<'a> {
    /// The marker in the write of the index that was listed.
    Listed(&'a Tag),
    /// The marker of this generation, in whatever write of the index.
    Generation(uuid::Uuid, Clearing),
}

/// Why a generation is cleared from its subject's index.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Clearing {
    /// Removed outright: no longer owed.
    Clear,
    /// Removed by disposal, which has its own durable work item.
    Dispose,
    /// Its fire completed: removed unless an arm met its claim.
    Settle,
}

/// What clearing a generation did.
enum Cleared {
    /// The generation was no longer indexed.
    Gone,
    /// The generation was removed; its invitation was in this shard.
    Removed(DueBucket),
    /// The generation is a claim an arm met: [`DueRegisters::settle`] re-times it.
    Rearmed,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use rtdb_attachment::due::{HoldFenceClose, ScopeJobDue};
    use crate::due_store::DueStore;
    use rtdb_cell_registers::records::MoveGuard;
    use rtdb_blob::{
        BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
        StagePayload, StorageRoot, Tag, UploadToken, key::ObjectKey, error::Result as StoreResult, memory::MemoryBlobStore,
    };
    use bytes::Bytes;

    fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

    #[test]
    fn a_stored_shard_reads_only_as_the_binary_prefix_of_a_hash() {
        for malformed in ["", "010", "01a0", "01/0", "../0"] {
            assert!(serde_json::from_value::<DueBucket>(serde_json::json!(malformed)).is_err(), "{malformed:?}");
        }
        let stored = serde_json::json!({ "0101": 7 });
        let revisions: RangeRevisions = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(&revisions).unwrap(), stored);
    }

    #[test]
    fn time_index_refuses_pre_cutover_erase_keys_like_malformed_keys() {
        let pool = Pool::new("p");
        let shard = DueBucket("0111".into());
        let prefix = queue_prefix(&pool, &shard);
        let key = |at, kind, issuer, token, generation| format!("{prefix}{at}/{kind}/{issuer}.{token}/{generation}");
        let at = "00000000000000000000";
        let issuer = "00000000000000000000000000000008";
        let generation = "00000000000000000000000000000001";
        let purge = "0000000000000011-p-s00000001-0000000000000007";
        for (kind, token) in [
            ("after_erase", purge),
            ("scope_job", "c0000000000000011-s00000001-00000000000000000000000000000009"),
            ("scope_job", "z0000000000000000-s00000001-00000000000000000000000000000009"),
            ("scope_job", "z0000000000000000-s00000001-0000000000000007-00000000000000000000000000000009"),
        ] {
            let stored = key(at, kind, issuer, token, generation);
            assert_eq!(DueWork::select(&pool, &shard, &stored).err().unwrap().code, rtdb_cell_registers::errors::DUE_KEY);
        }
        for stored in [
            key("0", "after_erase", issuer, purge, generation),
            key(at, "after_erase", "issuer", purge, generation),
            key(at, "after_erase", issuer, purge, "generation"),
            key(at, "after_erase", issuer, "0000000000000011-q-s00000001-0000000000000007", generation),
            key(at, "scope_job", issuer, "h0000000000000000-s00000000-00000000000000000000000000000009", generation),
        ] {
            assert_eq!(DueWork::select(&pool, &shard, &stored).err().unwrap().code, rtdb_cell_registers::errors::DUE_KEY);
        }
    }

    #[tokio::test]
    async fn a_key_that_cannot_be_read_is_named_and_kept_and_holds_nothing_up() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::PinExpiry, db(8));
        let bucket = marker.prefix();
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let key = format!("{}00000000000000000000/scope_job/{}/malformed", queue_prefix(&pool, &bucket), marker.id);
        let value = encode_envelope(DUE_FORMAT, &()).unwrap();
        timers.store.create(&key, value.clone()).await.unwrap();
        let newer = format!("{}00000000000000000010/a_newer_kind/{}/{}", queue_prefix(&pool, &bucket), marker.id, uuid::Uuid::from_u128(7).simple());
        timers.store.create(&newer, value.clone()).await.unwrap();
        timers.change_summary(&pool, &bucket, |summary| summary.publishing.insert(newer.clone(), 10).is_none()).await.unwrap();
        for scan in [QueueScan::Acquire, QueueScan::Repair] {
            let page = timers.repair_page(&pool, &bucket, None, scan, &mut String::new()).await.unwrap();
            assert_eq!(page.work.iter().map(|work| &work.marker).collect::<Vec<_>>(), [&marker], "the due that can be read is found");
            assert_eq!(page.strays.iter().cloned().collect::<std::collections::BTreeSet<_>>(), [
                StrayKey { key: key.clone(), unknown_kind: false }, StrayKey { key: newer.clone(), unknown_kind: true },
            ].into());
            assert!(!page.rescan, "a key that never can be read asks for no further listing");
        }
        assert_eq!(timers.first_ready_at(&pool, &bucket).await.unwrap(), Some(0), "its time counts, so the shard is not empty");
        for kept in [&key, &newer] {
            assert_eq!(timers.store.get_tagged(kept).await.unwrap().unwrap().0.as_ref(), value.as_slice());
        }
    }

    #[tokio::test]
    async fn a_reinserted_early_batch_wraps_after_the_later_ready_generation() {
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool, 20, DueKind::Collect, db(8));
        let mut deadlines = BTreeMap::new();
        for nonce in 1..=66 {
            let work = DueWork {
                marker: DueMarker { at: if nonce == 66 { 21 } else { 20 }, ..marker.clone() },
                shard: marker.prefix(), generation: uuid::Uuid::from_u128(nonce), waits: None,
            };
            deadlines.insert(work.key(), work);
        }
        let mut after = String::new();
        let first = crate::due_runner::take_ready(&mut deadlines, &mut after, 20);
        assert_eq!(first.len(), 64);
        for work in first { deadlines.insert(work.key(), work); }
        let second = crate::due_runner::take_ready(&mut deadlines, &mut after, 20);
        assert_eq!(second[0].generation, uuid::Uuid::from_u128(65));
        assert!(second.iter().all(|work| work.marker.at == 20));
        assert_eq!(deadlines.len(), 2);
    }

    #[tokio::test]
    async fn replenished_announcements_cannot_hide_the_next_generation() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Collect, db(8));
        let bucket = marker.prefix();
        let keys: Vec<_> = (1..=REPAIR_PAGE + 1).map(|id| DueWork {
            marker: marker.clone(), shard: bucket.clone(), generation: uuid::Uuid::from_u128(id as u128), waits: None,
        }.key()).collect();
        let mut after = String::new();
        for _ in 0..2 {
            timers.change_summary(&pool, &bucket, |summary| {
                summary.publishing.extend(keys.iter().cloned().map(|key| (key, 20)));
                true
            }).await.unwrap();
            timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut after).await.unwrap();
        }
        let held = timers.summary(&pool, &bucket).await.unwrap().unwrap();
        assert_eq!(held.publishing.len(), 1);
        assert!(!held.publishing.contains_key(keys.last().unwrap()));
    }

    #[tokio::test]
    async fn acquisition_yields_ready_work_and_finishes_the_page_range_despite_an_earlier_arm() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("p");
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Collect, db(8));
        let bucket = first.prefix();
        timers.arm_in_pool(&first, "n", None).await.unwrap();
        for nonce in 0..REPAIR_PAGE {
            let work = DueWork {
                marker: DueMarker { at: 21, ..first.clone() }, shard: bucket.clone(),
                generation: uuid::Uuid::from_u128(nonce as u128 + 1), waits: None,
            };
            timers.store.create(&work.key(), encode_envelope(DUE_FORMAT, &()).unwrap()).await.unwrap();
        }
        let page = timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap();
        assert_eq!(page.work.len(), REPAIR_PAGE);
        assert!(timers.current(&page.work[0]).await.unwrap());
        let earlier = (9..).map(|id| DueMarker::of_db(pool.clone(), 10, DueKind::Collect, db(id)))
            .find(|marker| marker.prefix() == bucket).unwrap();
        timers.arm_in_pool(&earlier, "n", None).await.unwrap();
        let last = timers.repair_page(&pool, &bucket, page.through, QueueScan::Acquire, &mut String::new()).await.unwrap();
        assert_eq!(last.work.len(), 1);
        assert!(last.through.is_none() && last.rescan);
        let again = timers.repair_page(&pool, &bucket, None, QueueScan::Repair, &mut String::new()).await.unwrap();
        assert_eq!(again.work[0].marker, earlier);
    }

    #[tokio::test]
    async fn removing_a_listed_minimum_mid_scan_needs_the_post_batch_pass_even_at_the_same_revision() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("p");
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Collect, db(8));
        let bucket = first.prefix();
        timers.arm_in_pool(&first, "n", None).await.unwrap();
        for marker in (9..).map(|id| DueMarker::of_db(pool.clone(), 30, DueKind::Collect, db(id)))
            .filter(|marker| marker.prefix() == bucket).take(REPAIR_PAGE)
        {
            timers.arm_in_pool(&marker, "n", None).await.unwrap();
        }
        let page = timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap();
        assert_eq!(page.work[0].marker, first);
        let cursor = page.through.unwrap();
        let revision = cursor.revision;
        timers.settle(&page.work[0], 20).await.unwrap();
        let tail = timers.repair_page(&pool, &bucket, Some(cursor), QueueScan::Acquire, &mut String::new()).await.unwrap();
        assert!(tail.through.is_none() && !tail.rescan);
        let stale = timers.summary(&pool, &bucket).await.unwrap().unwrap();
        assert_eq!((stale.revision, stale.next_due), (revision, Some(20)));
        let fresh = timers.repair_page(&pool, &bucket, None, QueueScan::Repair, &mut String::new()).await.unwrap();
        assert!(fresh.through.is_none());
        assert_eq!(fresh.work.len(), REPAIR_PAGE);
        assert_eq!(timers.summary(&pool, &bucket).await.unwrap().unwrap().next_due, Some(30));
    }

    #[tokio::test]
    async fn collection_pass_survives_restart_and_rejects_a_late_advance_across_wrap() {
        let store = DueStore::in_memory();
        let pool = Pool::new("source");
        let timers = store.timers();
        let next = ListContinuation::new("next");
        let first = timers.collection_pass(&pool).await.unwrap();
        timers.finish_collection_pass(first, Ok(Some(next.clone()))).await.unwrap();
        let stale = timers.collection_pass(&pool).await.unwrap();
        let restarted = DueStore::on(store.directory().clone(), rtdb_effects::system::entropy(), None);
        let timers = restarted.timers();
        assert!(timers.collection_pass(&Pool::new("destination")).await.unwrap().after().is_none());
        let resumed = timers.collection_pass(&pool).await.unwrap();
        assert_eq!(resumed.after(), Some(&next));
        timers.finish_collection_pass(resumed, Ok(None)).await.unwrap();
        let start = timers.collection_pass(&pool).await.unwrap();
        timers.finish_collection_pass(start, Ok(Some(next.clone()))).await.unwrap();
        timers.finish_collection_pass(stale, Ok(None)).await.unwrap();
        for _ in 0..2 {
            let pass = timers.collection_pass(&pool).await.unwrap();
            assert_eq!(pass.after(), Some(&next));
            assert!(timers.finish_collection_pass(pass, Err(invalid_key("bad continuation"))).await.is_err());
        }
        assert!(timers.collection_pass(&pool).await.unwrap().after().is_none());
    }

    #[test]
    fn marker_keys_round_trip() {
        let marker = DueMarker::of_db(Pool::new("p"), 12, DueKind::PinExpiry, db(3));
        assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
        assert_eq!(marker.db(), Some(db(3)));
    }

    /// A provider leaf that refuses to list.
    struct NoList(Arc<dyn BlobStore>);

    #[async_trait::async_trait]
    impl BlobStore for NoList {
        fn namespace(&self) -> &NamespaceId { self.0.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> StoreResult<CreateOutcome> { self.0.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> StoreResult<ReplaceOutcome> { self.0.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> StoreResult<rtdb_blob::DeleteOutcome> { self.0.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> StoreResult<Bytes> { self.0.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<BlobMeta> { self.0.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<Option<(Bytes, Tag)>> { self.0.get_tagged(key, ctx).await }
        async fn list_page(&self, _: Option<&ObjectKey>, _: Option<&ListContinuation>, _: usize, _: &ReadContext) -> StoreResult<ListPage> {
            panic!("listed the timer queue")
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> StoreResult<UploadToken> { self.0.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> StoreResult<CreateOutcome> { self.0.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> StoreResult<rtdb_blob::AbortOutcome> { self.0.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> StoreResult<Option<BlobMeta>> { self.0.completed(token).await }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    #[tokio::test]
    async fn markers_of_reads_exact_subject_keys_without_listing() {
        let (opened, _) = MemoryBlobStore::new("ns-due-queue")
            .open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| Arc::new(NoList(inner))).unwrap();
        let registers = DueStore::new(opened.registers);
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        timers.arm_in_pool(&marker, "x", Some("first")).await.unwrap();
        timers.arm_in_pool(&marker, "y", Some("second")).await.unwrap();
        let other = DueMarker::of_db(pool.clone(), 21, DueKind::Fork, db(2));
        timers.arm_in_pool(&other, "x", Some("other")).await.unwrap();
        assert_eq!(timers.marker_name(&marker).await.unwrap().as_deref(), Some("first"));
        assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [marker.clone()]);
        timers.clear(&marker).await.unwrap();
        assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
    }

    /// Two nodes can arm the timer of one id for the same instant.
    #[tokio::test]
    async fn an_attempt_clears_its_own_unbound_timer_and_not_that_of_a_later_one() {
        let registers = DueStore::in_memory();
        let (pool, timers) = (Pool::new("p"), registers.timers());
        let first = timers.arm_unbound(&pool, 20, db(1), "a", "20000").await.unwrap();
        let second = timers.arm_unbound(&pool, 20, db(1), "b", "20500").await.unwrap();
        timers.clear_armed(&first).await.unwrap();
        let left = timers.markers_of(&pool, &db(1).to_string()).await.unwrap();
        assert_eq!(left.iter().map(|marker| (marker.kind, marker.at)).collect::<Vec<_>>(), [(DueKind::Unbound, 20)]);
        assert_eq!(timers.due(&pool, &left[0].prefix(), 20, 8).await.unwrap().len(), 1, "it is still due, once");
        assert_eq!(timers.marker_name(&left[0]).await.unwrap().as_deref(), Some("20500"), "neither attempt loses time");
        timers.clear_armed(&second).await.unwrap();
        assert!(timers.markers_of(&pool, &db(1).to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn disposal_removes_a_pending_invitation_even_after_its_queue_row_was_deleted() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        let timers = registers.timers();
        timers.arm_in_pool(&marker, "node", None).await.unwrap();
        let shard = marker.prefix();
        let work = timers.due(&pool, &shard, 20, 1).await.unwrap().pop().unwrap();
        timers.change_summary(&pool, &shard, |value| {
            value.publishing.insert(work.key(), 20);
            true
        }).await.unwrap();
        timers.store.delete(&work.removable_key().unwrap()).await.unwrap();

        assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [marker.clone()]);
        timers.clear_disposed(&marker).await.unwrap();
        timers.clear_disposed(&marker).await.unwrap();
        assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
        assert!(timers.due(&pool, &shard, Millis::MAX, 1).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn settling_the_last_timer_deletes_its_index_and_a_stale_settle_spares_the_rearmed_timer() {
        let store = RegisterStore::in_memory();
        let maps = DueBucketMaps::default();
        let notices = LocalTimerNotices::default();
        let strays = StrayKeys::default();
        let entropy = rtdb_effects::system::entropy();
        let timers = DueRegisters { entropy: entropy.as_ref(), store: &store, maps: &maps, notices: &notices, strays: &strays };
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        timers.settle(&work, 20).await.unwrap();
        let key = subject_key(&pool, marker.subject()).unwrap();
        assert!(store.get_tagged(&key).await.unwrap().is_none());
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        timers.settle(&work, 20).await.unwrap();
        assert!(timers.armed(&marker).await.unwrap());
    }

    #[tokio::test]
    async fn due_registers_refuse_the_previous_format() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let subject = db(1).to_string();
        let key = subject_key(&pool, &subject).unwrap();
        registers.directory().shared().create(&key, encode_envelope(DUE_FORMAT - 1, &MarkerIndex::new()).unwrap()).await.unwrap();
        let error = registers.timers().markers_of(&pool, &subject).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn a_split_moves_an_existing_invitation_and_routes_new_ones_to_its_children() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 10, DueKind::Fork, db(1));
        let root = marker.prefix();
        let child = root.child(&marker).unwrap();
        timers.arm_in_pool(&marker, "n", Some("name")).await.unwrap();
        assert!(timers.split(&pool, &root).await.unwrap());
        let work = timers.due(&pool, &root, 10, 10).await.unwrap();
        timers.relocate(&work[0]).await.unwrap();
        let later = (20..).map(|at| DueMarker { at, ..marker.clone() })
            .find(|later| later.prefix() == root && root.child(later) == Some(child.clone())).unwrap();
        timers.arm_in_pool(&later, "n", None).await.unwrap();
        assert!(timers.due(&pool, &root, Millis::MAX, 10).await.unwrap().is_empty());
        assert_eq!(timers.due(&pool, &child, Millis::MAX, 10).await.unwrap().into_iter()
            .map(|work| work.marker).collect::<Vec<_>>(), [marker.clone(), later]);
        assert_eq!(timers.marker_name(&marker).await.unwrap().as_deref(), Some("name"));
    }

    #[tokio::test]
    async fn a_shard_map_without_merge_fences_is_refused() {
        let store = RegisterStore::in_memory();
        let maps = DueBucketMaps::default();
        let notices = LocalTimerNotices::default();
        let strays = StrayKeys::default();
        let entropy = rtdb_effects::system::entropy();
        let timers = DueRegisters { entropy: entropy.as_ref(), store: &store, maps: &maps, notices: &notices, strays: &strays };
        let pool = Pool::new("p");
        store.create(&bucket_map_key(&pool).unwrap(), encode_envelope(1, &serde_json::json!({"splits": []})).unwrap()).await.unwrap();
        assert_eq!(timers.buckets(&pool).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn empty_children_merge_and_an_armer_holding_the_old_route_rehomes_its_invitation() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        let root = marker.prefix();
        let child = root.child(&marker).unwrap();
        timers.split(&pool, &root).await.unwrap();
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let old = timers.entry(&marker).await.unwrap().unwrap();
        assert_eq!(old.shard, child);
        timers.merge_if_empty(&pool, &root).await.unwrap();
        assert!(timers.buckets(&pool).await.unwrap().contains(&(root.clone(), true)));

        timers.clear(&marker).await.unwrap();
        timers.merge_if_empty(&pool, &root).await.unwrap();
        assert!(timers.buckets(&pool).await.unwrap().contains(&(root.clone(), false)));
        assert!(timers.buckets(&pool).await.unwrap().iter().all(|(shard, _)| shard != &child));

        let key = subject_key(&pool, marker.subject()).unwrap();
        let stale = IndexedMarker { generation: uuid::Uuid::from_u128(99), ..old };
        let index = MarkerIndex::from([(marker.index_key(), stale.clone())]);
        cas_env(timers.store, Expected::at(&key, None).unwrap(), &index, DUE_FORMAT).await.unwrap().applied().unwrap();
        assert_eq!(timers.enqueue(&marker, stale).await.unwrap(), Some(root.clone()));
        assert!(timers.armed(&marker).await.unwrap());
        assert!(timers.due(&pool, &child, 20, 1).await.unwrap().is_empty());

        timers.clear(&marker).await.unwrap();
        timers.split(&pool, &root).await.unwrap();
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        assert_eq!(timers.entry(&marker).await.unwrap().unwrap().shard, child);
        assert!(timers.armed(&marker).await.unwrap());
    }

    #[tokio::test]
    async fn a_summary_without_the_merge_fence_is_refused() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let shard = DueBucket::roots().remove(0);
        let previous = serde_json::json!({"next_due": null, "publishing": {}});
        timers.store.create(&summary_key(&pool).unwrap(), encode_envelope(3, &previous).unwrap()).await.unwrap();
        assert_eq!(timers.due(&pool, &shard, 20, 1).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn a_later_invitation_changes_the_durable_range_revision_without_listing() {
        let (opened, _) = MemoryBlobStore::new("ns-due-queue")
            .open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| Arc::new(NoList(inner))).unwrap();
        let registers = DueStore::new(opened.registers);
        let timers = registers.timers();
        let pool = Pool::new("p");
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        let shard = first.prefix();
        let later = (2..=128).map(|id| DueMarker::of_db(pool.clone(), 30, DueKind::Fork, db(id)))
            .find(|later| later.prefix() == shard).unwrap();
        timers.arm_in_pool(&first, "writer", None).await.unwrap();
        let RegisterRead::Changed(Tagged { value: before, tag: seen }) = timers.range_revisions(&pool, None).await.unwrap()
            else { panic!("first revision") };
        assert!(matches!(timers.range_revisions(&pool, Some(&seen)).await.unwrap(), RegisterRead::Unchanged));
        timers.arm_in_pool(&later, "writer", None).await.unwrap();
        let RegisterRead::Changed(Tagged { value: after, .. }) = timers.range_revisions(&pool, Some(&seen)).await.unwrap()
            else { panic!("advanced revision") };
        assert!(after[&shard] > before[&shard]);
    }

    #[tokio::test]
    async fn a_future_summary_skips_listing_the_queue() {
        let (opened, _) = MemoryBlobStore::new("ns-due-queue")
            .open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| Arc::new(NoList(inner))).unwrap();
        let registers = DueStore::new(opened.registers);
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        assert!(timers.due(&pool, &marker.prefix(), 19, 8).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_runner_publishes_an_interrupted_invitation_from_the_summary() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let shard = marker.prefix();
        let work = timers.due(&pool, &shard, 20, 1).await.unwrap().pop().unwrap();
        let key = work.key();
        timers.change_summary(&pool, &shard, |value| {
            value.next_due = None;
            value.publishing.insert(key.clone(), 20);
            true
        }).await.unwrap();
        timers.store.delete(&work.removable_key().unwrap()).await.unwrap();
        assert!(!timers.armed(&marker).await.unwrap());
        let restored = timers.due(&pool, &shard, 20, 1).await.unwrap().pop().unwrap();
        assert_eq!(restored.key(), key);
        assert!(timers.current(&restored).await.unwrap());
    }

    #[tokio::test]
    async fn arm_and_retime_draw_distinct_generations_from_the_store_port() {
        use logkeeper_effects::{Entropy, EntropyFailed};
        struct Sequence(std::sync::atomic::AtomicU8);
        impl Entropy for Sequence {
            fn fill_bytes(&self, dest: &mut [u8]) -> std::result::Result<(), EntropyFailed> {
                let next = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if next > 2 { return Err(EntropyFailed); }
                dest.fill(next);
                Ok(())
            }
        }
        let registers = DueStore::on(rtdb_cell_registers::registers::Registers::in_memory(),
            std::sync::Arc::new(Sequence(1.into())), None);
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Erasure, db(1));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        assert_eq!(work.generation.as_bytes()[0], 1);
        let next = timers.retime(&work, 20, 30, Attempt::Retry { now: 20 }).await.unwrap().unwrap().work;
        assert_eq!(next.generation.as_bytes()[0], 2);
        let error = timers.retime(&next, 30, 40, Attempt::Retry { now: 30 }).await.err().unwrap();
        assert_eq!(error.code, rtdb_value::errors::ENTROPY);
        assert!(timers.current(&next).await.unwrap());
    }

    #[tokio::test]
    async fn a_retime_counts_failures_and_keeps_the_original_deadline() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Erasure, db(1));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let mut work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        let node = NodeId::new("n");
        for (attempt, expected, since) in [
            (Attempt::Retry { now: 50 }, 1, Some(50)), (Attempt::Claim { by: &node }, 1, Some(50)), (Attempt::Wait, 1, Some(50)),
            (Attempt::Retry { now: 90 }, 2, Some(50)), (Attempt::Succeeded, 0, None), (Attempt::Retry { now: 130 }, 1, Some(130)),
        ] {
            let at = work.marker.at + 1_000;
            let retimed = timers.retime(&work, 0, at, attempt).await.unwrap().unwrap();
            assert_eq!(retimed.failures, expected);
            assert_eq!(retimed.failing_since, since, "the first failure since the last success");
            assert_eq!(retimed.work.marker.at, at);
            assert_eq!(timers.markers_of(&pool, &marker.subject().to_owned()).await.unwrap(), [retimed.work.marker.clone()]);
            assert_eq!(timers.marker_deadline(&retimed.work.marker).await.unwrap(), 20);
            let claim = matches!(attempt, Attempt::Claim { .. }).then(|| DueClaim { node: node.clone(), shard: work.bucket().clone(), rearmed: false });
            assert_eq!(timers.invitation(&retimed.work.marker).await.unwrap(), Invitation::Armed { claim }, "only a claim's successor records its claim");
            assert!(!timers.current(&work).await.unwrap(), "the retired generation is never fired again");
            work = retimed.work;
        }

        let next = DueMarker { at: 7_000, ..marker.clone() };
        timers.arm_in_pool(&next, "n", None).await.unwrap();
        let new = timers.due(&pool, &next.prefix(), 7_000, 8).await.unwrap().into_iter().find(|work| work.marker == next).unwrap();
        let failed = timers.retime(&new, 7_500, 8_000, Attempt::Retry { now: 7_500 }).await.unwrap().unwrap();
        assert_eq!((failed.failures, failed.failing_since), (1, Some(7_500)), "another due of the kind inherits nothing");
    }

    /// A head that selects the move while it holds `true`.
    struct FixedHead(std::sync::atomic::AtomicBool);

    #[async_trait::async_trait]
    impl crate::selected_move::MoveHead for FixedHead {
        async fn selects(&self) -> Result<bool> { Ok(self.0.load(std::sync::atomic::Ordering::SeqCst)) }
    }

    #[tokio::test]
    async fn the_source_of_a_move_hands_over_what_it_holds_and_only_while_the_head_selects_the_move() {
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let (from, to) = (Pool::new("source"), Pool::new("destination"));
        let (home, other) = (db(1), db(3));
        let cell = rtdb_store::register::Cell::new("c1");
        let records = registers.control_records();
        let order = rtdb_cell_registers::records::Relocation::Balance(uuid::Uuid::from_u128(99));
        records.publish_unnamed_route(&cell, &from, home).await.unwrap();
        let rtdb_cell_registers::records::MoveReservation::Selected(stamp) = records.reserve_route_move(
            &cell, &from, &to, home, rtdb_cell_registers::records::RouteGeneration::FIRST, &order,
            rtdb_cell_registers::records::MoveAdmission::Order { name: None },
        ).await.unwrap() else { panic!("expected a selected move") };
        let authority = rtdb_cell_registers::records::MoveAuthority::Route(stamp);
        let head = FixedHead(std::sync::atomic::AtomicBool::new(false));
        let collect = DueMarker::of_db(from.clone(), 20, DueKind::Collect, home);
        let unbound = DueMarker::of_db(from.clone(), 20, DueKind::Unbound, home);
        let elsewhere = DueMarker::of_db(from.clone(), 20, DueKind::PinExpiry, other);
        for marker in [&collect, &unbound, &elsewhere] {
            timers.arm_in_pool(marker, "source", None).await.unwrap();
        }
        let work = timers.due(&from, &collect.prefix(), collect.at, 8).await.unwrap()
            .into_iter().find(|work| work.marker == collect).unwrap();
        let owner = NodeId::new("source");
        let claimed = timers.retime(&work, 0, 100, Attempt::Claim { by: &owner }).await.unwrap().unwrap();
        assert_eq!(records.publish_route_move(&cell, &from, home, &order).await.unwrap(), Some(stamp));
        let guard = MoveGuard::new(
            &records, &cell, home, &from, &to, &authority, rtdb_cell_registers::records::MovePhase::MarkSource,
        );
        let guard = SelectedMove::new(&guard, &head);
        // The route still admits a move that its head no longer selects. What the pool holds then is not the move's.
        assert!(crate::due_runner::row_deadlines::retire_move(&registers, &cell, &guard).await.is_err());
        assert!(timers.armed(&claimed.work.marker).await.unwrap());
        head.0.store(true, std::sync::atomic::Ordering::SeqCst);
        let late = DueMarker::of_db(from.clone(), 30, DueKind::PinExpiry, home);
        timers.arm_in_pool(&late, "a caller that read the route before", None).await.unwrap();
        for _ in 0..2 {
            crate::due_runner::row_deadlines::retire_move(&registers, &cell, &guard).await.unwrap();
        }
        assert!(!timers.armed(&claimed.work.marker).await.unwrap());
        assert!(!timers.armed(&late).await.unwrap());
        assert!(timers.armed(&DueMarker::of_db(to.clone(), 20, DueKind::Collect, home)).await.unwrap(), "at the time it was armed for");
        assert!(timers.armed(&DueMarker::of_db(to.clone(), 30, DueKind::PinExpiry, home)).await.unwrap(), "no due is in neither pool");
        assert_eq!(timers.markers_of(&to, collect.subject()).await.unwrap().len(), 2, "a repeated hand-over stays one item");
        assert!(timers.armed(&unbound).await.unwrap());
        assert!(timers.armed(&elsewhere).await.unwrap());
    }

    #[tokio::test]
    async fn one_generation_is_claimed_once_however_many_runners_race_for_it() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Collect, db(2));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        let nodes: Vec<_> = (0..8).map(|id| NodeId::new(format!("n{id}"))).collect();
        let claims = futures::future::join_all(nodes.iter().map(|by| timers.retime(&work, 0, 60_020, Attempt::Claim { by }))).await;
        let won: Vec<_> = claims.into_iter().map(Result::unwrap).flatten().collect();
        assert_eq!(won.len(), 1, "exactly one runner holds the claim");
        let Invitation::Armed { claim: Some(claim) } = timers.invitation(&won[0].work.marker).await.unwrap() else {
            panic!("the claim's successor records its claim");
        };
        assert!(nodes.contains(&claim.node));
        assert_eq!(&claim.shard, work.bucket());
        assert_eq!(timers.markers_of(&pool, &marker.subject().to_owned()).await.unwrap(), [won[0].work.marker.clone()]);
        assert!(timers.due(&pool, &marker.prefix(), 60_019, 8).await.unwrap().is_empty());
        let due: Vec<_> = timers.due(&pool, &won[0].work.bucket().clone(), 60_020, 8).await.unwrap();
        assert_eq!(due, [won[0].work.clone()], "the claim's successor fires when the claim lapses");
    }

    #[tokio::test]
    async fn early_repair_fences_a_successor_before_it_can_be_scavenged() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Collect, db(3));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let first = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        let subject = subject_key(&pool, marker.subject()).unwrap();
        let mut observed = read_env::<MarkerIndex>(timers.store, &subject, DUE_FORMAT).await.unwrap().unwrap();
        let generation = uuid::Uuid::from_u128(99);
        let later = marker.retimed(40, generation);
        let work = DueWork { shard: later.prefix(), marker: later, generation, waits: None };
        let mut entry = observed.value.remove(&marker.index_key()).unwrap();
        entry.generation = generation;
        entry.shard = work.shard.clone();
        observed.value.insert(work.marker.index_key(), entry);
        assert!(timers.announce(&work).await.unwrap());
        assert!(timers.repair_page(&pool, &work.shard, None, QueueScan::Acquire, &mut String::new()).await.unwrap().work.contains(&work));
        assert!(!timers.current(&work).await.unwrap());
        assert!(cas_env(timers.store, Expected::held(&observed.tag), &observed.value, DUE_FORMAT)
            .await.unwrap().applied().is_none());
        assert!(timers.current(&first).await.unwrap());
        assert!(timers.retime(&first, 0, 40, Attempt::Wait).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn an_announced_successor_survives_a_crash_before_its_publication() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::RowExpiry, db(3));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        let retimed = timers.retime(&work, 0, 5_020, Attempt::Succeeded).await.unwrap().unwrap();
        let successor = retimed.work;
        timers.change_summary(&pool, successor.bucket(), |value| {
            value.next_due = None;
            value.publishing.insert(successor.key(), successor.marker.at);
            true
        }).await.unwrap();
        timers.store.delete(&successor.removable_key().unwrap()).await.unwrap();
        let rebuilt = timers.repair_page(&pool, successor.bucket(), None, QueueScan::Acquire, &mut String::new()).await.unwrap().work;
        assert_eq!(rebuilt, [successor.clone()], "a new shard owner publishes what the summary announced");
        assert!(timers.current(&successor).await.unwrap());
    }

    #[tokio::test]
    async fn hold_close_rearms_the_existing_scope_marker_and_keeps_the_member_payload() {
        use rtdb_dues::DueReporter;

        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let issuer = db(3);
        let timers = registers.timers();
        let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "n");
        let payload = r#"{"job":"HoldFenceClose","owner":0,"database":"00000000-0000-0000-0000-000000000003","erase":0}"#;
        let prior = DueMarker {
            pool: pool.clone(),
            at: 20,
            kind: DueKind::ScopeJob,
            id: "00000000000000000000000000000003.h0000000000000000-s00000000-00000000000000000000000000000003".to_owned(),
        };
        timers.arm_database_due(&pool, &DatabaseDue::named(prior.clone(), "old", payload.to_owned()).advancing()).await.unwrap();

        reporter.arm_hold_fence_close(HoldFenceClose(issuer.0), issuer.0).await.unwrap();
        reporter.arm_hold_fence_close(HoldFenceClose(issuer.0), issuer.0).await.unwrap();

        let now = DueMarker { at: 0, ..prior };
        assert_eq!(timers.markers_of(&pool, now.subject()).await.unwrap(), [now.clone()]);
        assert_eq!(timers.marker_name(&now).await.unwrap().as_deref(), Some(payload));

        let due = ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer.0));
        assert!(now.names_scope_job(issuer, &due));
        assert!(!now.names_scope_job(issuer, &ScopeJobDue::HoldFenceClose(HoldFenceClose(db(4).0))));
    }

    #[tokio::test]
    async fn an_after_erase_claim_binds_its_full_owner_payload() {
        use rtdb_attachment::due::AfterErase;

        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let issuer = db(3);
        let node = NodeId::new("n");
        let timers = registers.timers();
        let after = AfterErase::router_retirement(issuer.0, 5);
        let marker = DueMarker::after_erase(pool.clone(), issuer, &after);
        let payload = serde_json::to_string(&after).unwrap();
        timers.arm_in_pool(&marker, node.as_str(), Some(&payload)).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        timers.retime(&work, 0, 100, Attempt::Claim { by: &node }).await.unwrap().unwrap();

        let other_database = AfterErase { database: db(5).0, ..after.clone() };
        assert_eq!(marker, DueMarker::after_erase(pool.clone(), issuer, &other_database));
        assert!(timers.holds_after_erase_claim(pool.clone(), issuer, &after, &node, 21).await.unwrap());
        assert!(!timers.holds_after_erase_claim(pool.clone(), issuer, &other_database, &node, 21).await.unwrap());
        assert!(!timers.holds_after_erase_claim(pool, issuer, &after, &node, 100).await.unwrap());
    }

    #[tokio::test]
    async fn maintenance_rearmed_during_a_claim_survives_its_settlement() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let database = db(3);
        let node = NodeId::new("n");
        let timers = registers.timers();
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Maintenance, database);
        timers.arm_in_pool(&first, node.as_str(), None).await.unwrap();
        let work = timers.due(&pool, &first.prefix(), 20, 1).await.unwrap().pop().unwrap();
        let claim = timers.retime(&work, 0, 100, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        assert!(timers.holds_maintenance_claim(&pool, database, &crate::due_runner::MaintenanceWork::Pass, &node, 21).await.unwrap());
        let next = DueMarker::of_db(pool.clone(), 25, DueKind::Maintenance, database);
        timers.arm_in_pool(&next, node.as_str(), None).await.unwrap();
        timers.settle(&claim.work, 22).await.unwrap();
        assert!(!timers.holds_maintenance_claim(&pool, database, &crate::due_runner::MaintenanceWork::Pass, &node, 22).await.unwrap());
        // The collection of any member asks for a prune, and it holds no maintenance claim.
        assert!(timers.holds_maintenance_claim(&pool, database, &crate::due_runner::MaintenanceWork::PruneHistory, &node, 22).await.unwrap());
        let owed = timers.markers_of(&pool, first.subject()).await.unwrap();
        assert_eq!(owed, [DueMarker::of_db(pool, 22, DueKind::Maintenance, database)]);
    }

    #[tokio::test]
    async fn the_family_wake_kind_is_deleted_and_its_name_no_longer_parses() {
        // SHARD-v2 R53 hard cutover: no state is read through a shim for a pre-cutover kind (unrun).
        assert!(DueKind::ALL.iter().all(|kind| kind.as_str() != "resolve_family"));
        assert_eq!(DueKind::parse("resolve_family"), None);
        let pool = Pool::new("p");
        assert_eq!(DueMarker::from_index(&pool, &db(4).to_string(), "0/resolve_family/000000000000000b"), None);
    }

    #[tokio::test]
    async fn armed_row_deadlines_page_the_pool_by_due_time_and_selection_and_skip_other_kinds_and_cleared_ones() {
        use rtdb_value::id::TableRef;

        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let timer = |role: &str, at_millis: i64, id: u128| EventTimer {
            target: rtdb_attachment::timer::DueTarget::Unsharded, id: TimerId::of_test(id),
            table: TableRef::new("app", "ranges"), role: role.into(), at_micros: at_millis * 1_000,
        };
        let arm = |db: Db, row: EventTimer| {
            let timers = registers.timers();
            let pool = pool.clone();
            async move {
                let marker = DueMarker::of_row_deadline(pool, db, &row);
                timers.arm_in_pool(&marker, "n", Some(&serde_json::to_string(&row).unwrap())).await.unwrap();
                marker
            }
        };
        let owner_a = arm(db(1), timer("owner", 1_000, 11)).await;
        arm(db(2), timer("owner", 2_000, 12)).await;
        arm(db(3), timer("owner", 9_000, 13)).await;
        arm(db(4), timer("lease", 1_500, 14)).await;
        timers.arm_in_pool(&DueMarker::of_db(pool.clone(), 1_200, DueKind::Fork, db(5)), "n", None).await.unwrap();

        let owners = |_: Db, timer: &EventTimer| timer.role == "owner";
        let everyone = || RefusedDatabases(Vec::new());
        let page = timers.armed_row_deadlines(&pool, (0, 3_000), None, 64, 1024, everyone(), owners).await.unwrap();
        assert_eq!(page.resume, None);
        let mut listed: Vec<_> = page.deadlines.iter().map(|armed| (armed.db, armed.timer.id, armed.due_at)).collect();
        listed.sort();
        assert_eq!(listed, [(db(1), TimerId::of_test(11), 1_000), (db(2), TimerId::of_test(12), 2_000)]);

        let mut paged = Vec::new();
        let mut resume = None;
        loop {
            let page = timers.armed_row_deadlines(&pool, (0, 3_000), resume.as_ref(), 1, 1024, everyone(), owners).await.unwrap();
            assert!(page.deadlines.len() <= 1);
            paged.extend(page.deadlines.into_iter().map(|armed| armed.db));
            match page.resume { Some(next) => resume = Some(next), None => break }
        }
        paged.sort();
        paged.dedup();
        assert_eq!(paged, [db(1), db(2)], "pages of one cover the window");

        let narrow = timers.armed_row_deadlines(&pool, (0, 3_000), None, 64, 1, everyone(), owners).await.unwrap();
        assert!(narrow.deadlines.len() <= 1 && narrow.resume.is_some(), "a page examines at most its scan budget");

        timers.clear(&owner_a).await.unwrap();
        let page = timers.armed_row_deadlines(&pool, (0, 3_000), None, 64, 1024, everyone(), owners).await.unwrap();
        assert_eq!(page.deadlines.iter().map(|armed| armed.db).collect::<Vec<_>>(), [db(2)], "a cleared deadline is not armed");
        assert_eq!(page.unnamed, 0);

        let shard = DueMarker::of_row_deadline(pool.clone(), db(2), &timer("owner", 2_000, 12)).prefix();
        for (at, kind) in [(1, "row_deadline"), (2, "a_newer_kind")] {
            let key = format!("{}{at:020}/{kind}/x/y", queue_prefix(&pool, &shard));
            registers.directory().shared().create(&key, encode_envelope(1, &()).unwrap()).await.unwrap();
        }
        for scan in [1, 1024] {
            let (mut listed, mut unnamed, mut resume) = (Vec::new(), 0, None);
            loop {
                let page = timers.armed_row_deadlines(&pool, (0, 3_000), resume.as_ref(), 64, scan, everyone(), owners).await.unwrap();
                unnamed += page.unnamed;
                listed.extend(page.deadlines.into_iter().map(|armed| armed.db));
                match page.resume { Some(next) => resume = Some(next), None => break }
            }
            assert_eq!(listed, [db(2)], "scan {scan}: a key that names no database hides no deadline behind it");
            assert!(unnamed >= 1, "scan {scan}: the pages count it, and a due of another kind is none");
        }
    }

    #[tokio::test]
    async fn an_armed_page_neither_counts_nor_names_the_deadline_of_a_database_that_its_caller_may_not_see() {
        use rtdb_value::id::TableRef;

        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let (own, other) = (db(1), db(2));
        for (owner, at_millis, id) in [(other, 1_000, 21), (other, 1_000, 22), (other, 1_000, 23), (own, 2_000, 11), (other, 2_500, 24)] {
            let row = EventTimer {
                target: rtdb_attachment::timer::DueTarget::Unsharded, id: TimerId::of_test(id),
                table: TableRef::new("app", "ranges"), role: "owner".into(), at_micros: at_millis * 1_000,
            };
            let marker = DueMarker::of_row_deadline(pool.clone(), owner, &row);
            timers.arm_in_pool(&marker, "n", Some(&serde_json::to_string(&row).unwrap())).await.unwrap();
        }
        let gate = || RefusedDatabases(vec![other]);
        let hidden = other.to_string();
        for (limit, scan) in [(1, 1024), (64, 1), (64, 2)] {
            let mut listed = Vec::new();
            let mut resume = None;
            let mut pages = 0;
            loop {
                let page = timers.armed_row_deadlines(&pool, (0, 3_000), resume.as_ref(), limit, scan, gate(), |_, _| true).await.unwrap();
                listed.extend(page.deadlines.into_iter().map(|armed| (armed.db, armed.timer.id)));
                let Some(next) = page.resume else { break };
                assert!(!next.suffix(&pool).contains(&hidden), "limit {limit}, scan {scan}: {}", next.suffix(&pool));
                resume = Some(next);
                pages += 1;
                assert!(pages < 64, "limit {limit}, scan {scan}: the walk goes on");
            }
            listed.dedup();
            assert_eq!(listed, [(own, TimerId::of_test(11))], "limit {limit}, scan {scan}");
        }
        let first = timers.armed_row_deadlines(&pool, (0, 3_000), None, 1, 1024, gate(), |_, _| true).await.unwrap();
        assert_eq!(first.deadlines.len(), 1, "the refused deadlines before it take no place on the page");
    }

    #[test]
    fn an_armed_deadline_position_names_a_well_formed_bucket_and_round_trips_its_suffix() {
        let pool = Pool::new("p");
        let shard = DueBucket::roots().remove(3);
        let suffix = format!("{:020}/row_deadline/x/y", 5);
        let position = ArmedDeadlinePosition::from_parts(&pool, shard.as_str().into(), &suffix).unwrap();
        assert_eq!(position.after, format!("{}{suffix}", queue_prefix(&pool, &shard)));
        assert_eq!(position.suffix(&pool), suffix);
        assert_eq!(position.bucket(), &shard);
        assert!(ArmedDeadlinePosition::from_parts(&pool, "012".into(), &suffix).is_none());
        assert!(ArmedDeadlinePosition::from_parts(&pool, "01a1".into(), &suffix).is_none());
        assert!(ArmedDeadlinePosition::from_parts(&pool, shard.as_str().into(), "").is_none());
    }

    #[test]
    fn due_bucket_names_preserve_the_claim_bytes_and_rank_key() {
        let bucket = DueBucket::roots().remove(3);
        let claim = DueClaim { node: NodeId::new("n"), shard: bucket.clone(), rearmed: false };
        let write = rtdb_store::register::WriteId::from_uuid(uuid::Uuid::from_u128(1)).unwrap();
        assert_eq!(
            rtdb_store::register::encode_envelope_with_id(DUE_FORMAT, write, &claim).unwrap().as_slice(),
            format!(
                r#"{{"format":{DUE_FORMAT},"write":"00000000-0000-0000-0000-000000000001","value":{{"node":"n","shard":"0011","rearmed":false}}}}"#,
            ).as_bytes(),
        );
        assert_ne!(
            encode_envelope(DUE_FORMAT, &claim).unwrap(),
            encode_envelope(DUE_FORMAT, &claim).unwrap(),
            "ordinary due claim writes draw fresh write identities",
        );
        assert_eq!(bucket.rank_key(&Pool::new("p")), "due/p/queue/0011");
    }

    #[tokio::test]
    async fn an_arm_finds_its_item_under_a_claimed_or_backed_off_generation_and_never_starts_a_second_chain() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db(5));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
        let node = NodeId::new("n");
        let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        timers.arm_in_pool(&marker, "report", None).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [claim.work.marker.clone()]);
        let Invitation::Armed { claim: Some(held) } = timers.invitation(&claim.work.marker).await.unwrap() else {
            panic!("the claim stands");
        };
        assert!(held.rearmed, "the absorbed arm marks the claim re-armed");

        let backoff = timers.retime(&claim.work, 60_000, 61_000, Attempt::Retry { now: 60_000 }).await.unwrap().unwrap();
        for _ in 0..3 {
            timers.arm_in_pool(&marker, "report", None).await.unwrap();
        }
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [backoff.work.marker.clone()]);
        assert_eq!(timers.invitation(&backoff.work.marker).await.unwrap(), Invitation::Armed { claim: None });
        assert_eq!(backoff.work.marker.at, 61_000, "reports never re-time a backed-off chain");

        let later = DueMarker { at: 7_000, ..marker.clone() };
        timers.arm_in_pool(&later, "report", None).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap().len(), 2, "another deadline is another item");
    }

    /// A collection that finds only a pack to look at in a day must not put off what an erase owes in the meantime.
    #[tokio::test]
    async fn an_arm_for_now_brings_forward_a_pass_that_an_earlier_act_postponed() {
        for kind in [DueKind::Collect, DueKind::Maintenance] {
            let registers = DueStore::in_memory();
            let pool = Pool::new("p");
            let timers = registers.timers();
            let node = NodeId::new("n");
            let marker = DueMarker::of_db(pool.clone(), 0, kind, db(5));
            timers.arm_in_pool(&marker, "n", None).await.unwrap();
            let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();
            let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
            let postponed = timers.retime_fire(&claim.work, 10, 86_400_000, Attempt::Succeeded).await.unwrap().unwrap();
            assert_eq!(postponed.work.marker.at, 86_400_000);

            timers.arm_in_pool(&marker, "erase", None).await.unwrap();
            let held = timers.markers_of(&pool, marker.subject()).await.unwrap();
            assert_eq!(held.iter().map(|held| held.at).collect::<Vec<_>>(), [0], "one item, due now: {kind:?}");

            let work = timers.due(&pool, &held[0].prefix(), 0, 8).await.unwrap().pop().unwrap();
            let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
            timers.arm_in_pool(&marker, "erase", None).await.unwrap();
            let again = timers.retime_fire(&claim.work, 20, 86_400_000, Attempt::Succeeded).await.unwrap().unwrap();
            assert_eq!(again.work.marker.at, 20, "the act read before the arm that met its claim: {kind:?}");
        }
    }

    #[tokio::test]
    async fn a_delayed_maintenance_arm_brings_forward_a_postponed_pass() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let node = NodeId::new("n");
        let initial = crate::database_dues::DatabaseDue::after(&pool, db(7), DueKind::Maintenance, 0, 4_000, "n");
        timers.arm_database_due(&pool, &initial).await.unwrap();
        let work = timers.due(&pool, &initial.marker.prefix(), 4_000, 8).await.unwrap().pop().unwrap();
        let claim = timers.retime(&work, 4_000, 64_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        let postponed = timers.retime_fire(&claim.work, 4_010, 2_400_000, Attempt::Succeeded).await.unwrap().unwrap();
        assert_eq!(postponed.work.marker.at, 2_400_000);

        // Fresh writes arm a delayed maintenance pass: it must pull the 40-minute postponed pass forward.
        let sooner = crate::database_dues::DatabaseDue::after(&pool, db(7), DueKind::Maintenance, 5_000, 4_000, "n");
        timers.arm_database_due(&pool, &sooner).await.unwrap();
        let held = timers.markers_of(&pool, initial.marker.subject()).await.unwrap();
        assert_eq!(held.iter().map(|m| m.at).collect::<Vec<_>>(), [9_000]);

        // An arm for a later time keeps the earlier scheduled pass.
        let later = crate::database_dues::DatabaseDue::after(&pool, db(7), DueKind::Maintenance, 6_000, 4_000, "n");
        timers.arm_database_due(&pool, &later).await.unwrap();
        let held = timers.markers_of(&pool, initial.marker.subject()).await.unwrap();
        assert_eq!(held.iter().map(|m| m.at).collect::<Vec<_>>(), [9_000]);
    }

    #[tokio::test]
    async fn an_arm_for_now_leaves_a_deadline_that_has_not_come() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let expiry = DueMarker::of_db(pool.clone(), 7_000, DueKind::Collect, db(5));
        timers.arm_in_pool(&expiry, "pin", None).await.unwrap();
        timers.arm_in_pool(&DueMarker { at: 0, ..expiry.clone() }, "erase", None).await.unwrap();
        let held = timers.markers_of(&pool, expiry.subject()).await.unwrap();
        assert_eq!(held.iter().map(|held| held.at).collect::<Vec<_>>(), [0, 7_000]);
    }

    #[tokio::test]
    async fn a_settle_re_times_an_item_an_arm_met_while_its_claim_ran() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let node = NodeId::new("n");
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RowExpiry, db(6));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
        let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        timers.arm_in_pool(&marker, "report", None).await.unwrap();
        timers.settle(&claim.work, 5_000).await.unwrap();
        let rearmed = timers.markers_of(&pool, marker.subject()).await.unwrap();
        assert_eq!(rearmed.iter().map(|marker| (marker.kind, marker.at)).collect::<Vec<_>>(), [(DueKind::RowExpiry, 5_000)]);
        assert_eq!(timers.invitation(&rearmed[0]).await.unwrap(), Invitation::Armed { claim: None });

        let work = timers.due(&pool, &rearmed[0].prefix(), 5_000, 8).await.unwrap().into_iter()
            .find(|work| work.marker == rearmed[0]).unwrap();
        let claim = timers.retime(&work, 0, 65_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        timers.settle(&claim.work, 6_000).await.unwrap();
        assert!(timers.markers_of(&pool, marker.subject()).await.unwrap().is_empty(), "a claim no arm met settles");
    }

    #[tokio::test]
    async fn a_scope_advance_beats_a_pending_retime_without_resetting_failures() {

        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let timers = registers.timers();
        let issuer = db(8);
        let due = ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer.0));
        let payload = serde_json::to_string(&due).unwrap();
        let marker = DueMarker::scope_job(pool.clone(), 500, &due);
        timers.arm_database_due(&pool, &DatabaseDue::named(marker.clone(), "close", payload.clone()).advancing()).await.unwrap();
        let earlier = DueMarker { at: 100, ..marker.clone() };
        timers.arm_database_due(&pool, &DatabaseDue::named(earlier.clone(), "owner open", payload.clone()).advancing()).await.unwrap();
        timers.arm_database_due(&pool, &DatabaseDue::named(marker.clone(), "late reconciliation", payload.clone()).advancing()).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [earlier.clone()]);

        let armed = timers.due(&pool, &earlier.prefix(), 100, 8).await.unwrap().pop().unwrap();
        assert_eq!(armed.marker, earlier);
        let retried = timers.retime(&armed, 110, 120, Attempt::Retry { now: 110 }).await.unwrap().unwrap();
        let node = NodeId::new("n");
        let held = timers.retime(&retried.work, 0, 60_000, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        timers.arm_database_due(&pool, &DatabaseDue::named(DueMarker { at: 125, ..marker.clone() }, "purge", payload.clone()).advancing()).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [held.work.marker.clone()]);
        let waited = timers.retime_fire(&held.work, 126, 62_000, Attempt::Wait).await.unwrap().unwrap();
        assert_eq!(waited.failures, 1);
        assert_eq!(waited.work.marker.at, 126);
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [waited.work.marker.clone()]);
        assert_eq!(timers.invitation(&waited.work.marker).await.unwrap(), Invitation::Armed { claim: None });
    }
}
