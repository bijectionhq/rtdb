//! Generic conditional register primitive (Pass C §3.1, §3.6, T4, T45–T47).
//!
//! `rtdb-store::register` owns only the generic primitive:
//! - format-versioned JSON envelope and decode refusal,
//! - [`Tagged<T>`], [`Register<T>`] and create-once,
//! - [`RemovableRegister<T>`], which alone can delete, and which only a family declared with deletion has,
//! - [`Register::exchange`], the one way to change a record by a rule: read it, let a step rule on it, and write over
//!   exactly that reading,
//! - [`RegisterFamily`] declarations whose constructors are the sole key builders, emitting
//!   `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment,
//! - key-bounds checks and macro-built [`Owner`] segments so cross-owner collisions cannot be
//!   written.
//!
//! Control-plane and application register families are declared by their owners.

use std::{collections::BTreeSet, fmt, time::Duration};
use std::{marker::PhantomData, num::NonZeroU64};

use bytes::Bytes;
use logkeeper_law::{settle_tagged_delete, settle_tagged_mutation, settled_tagged_write};
/// The send-doubt latch and settlement verdicts every identified register mutation shares, whatever store carries it.
pub use logkeeper_law::{Attempt, MutationSends, Sent, TaggedSettlement};
use rtdb_value::{error::{Anomaly, Result}, page::{Page, PageSize}};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

pub use rtdb_blob::{DeleteOutcome, ListContinuation, ListingWalk};
use rtdb_blob::{
    ChildPage, ChildRequest, CreateOutcome, ReadContext, ReadContextSource, RegisterSpace, ReplaceOutcome, StorageRoot, TaggedObject, error::Error, key::ObjectKey,
    memory::MemoryBlobStore,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
pub use family::{GrantClass, Owner, RegisterFamily, ScopeKind};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exchange;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod numbered_edit;
mod tag;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_discipline;
use answer_step::{
    Answer, DeleteDone, DeleteProof, DeleteReply, DeleteStanding, Proof, SendKind, SettledLanding, Standing, Told,
    cas_reply_answer, delete_proved, delete_reply_answer, is_non_nil_bytes, proved, same_record,
    settled_landing as answer_settled_landing, told, unwritten_answer,
};
pub(crate) use answer_step::format_matches;
pub use exchange::{Attempts, Ruling};
use exchange::{After, Judged, Landing, Proposal, Rounds, judge};
pub use key_step::MAX_REGISTER_KEY_BYTES;
pub use tag::{Expected, Tag};
pub use write_discipline::WriteDiscipline;

/// Default upper bound on CAS retry attempts before returning [`UpdateOutcome::Contended`].
pub const DEFAULT_CAS_BUDGET: usize = 16;

/// Anomaly code returned when a register write's transport outcome is unknown: re-read before acting.
pub const OUTCOME_UNKNOWN: &str = "rtdb.directory/outcome-unknown";

/// Anomaly code returned when a bounded CAS update exhausts its retry budget.
pub const CONTENDED: &str = "rtdb.register/contended";

/// Milliseconds since the Unix epoch, by the writer's or the reader's clock.
pub type Millis = i64;
/// Microseconds since the Unix epoch on the Store clock.
pub type Micros = i64;

macro_rules! scope_component {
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

scope_component!(
    /// A pool: the unit of compute isolation and the scope of every [`ScopeKind::Pool`] register key.
    Pool
);
scope_component!(
    /// A cell: the scope of every [`ScopeKind::Cell`] register key.
    Cell
);
scope_component!(
    /// A storage domain: the unit of object and key isolation, and the scope of every [`ScopeKind::Domain`] key.
    Domain
);
scope_component!(
    /// A node id, as named by the node's certificate. Members are keyed by it, never by a key digest.
    NodeId
);

/// A database id: one history, never reused, written as simple hex in register keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Db(pub uuid::Uuid);

impl fmt::Display for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0.simple()) }
}

impl fmt::Display for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.segment)
    }
}

/// Declares the crate name as the durable owner segment for a register family.
/// Use `persisted` to retain the deployed segment when the declaration moves to another crate.
#[macro_export]
macro_rules! register_owner {
    () => {
        $crate::register::Owner::__from_macro_segment(env!("CARGO_PKG_NAME"))
    };
    (persisted $segment:literal) => {
        $crate::register::Owner::__from_macro_segment($segment)
    };
}

impl fmt::Display for ScopeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Display for GrantClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl RegisterFamily {
    /// Builds one validated register key under this family:
    /// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>[/<suffix>...]`.
    pub fn key(self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        let mut built = self.base(scope)?;
        for segment in suffix {
            check_component(segment)?;
            built.push('/');
            built.push_str(segment);
        }
        check_key_bounds(&built)?;
        Ok(RegisterKey(built, self))
    }

    /// Builds a validated listing prefix ending in `/`:
    /// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/[<suffix>/...]`.
    pub fn prefix(self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        let mut built = self.base(scope)?;
        for segment in suffix {
            check_component(segment)?;
            built.push('/');
            built.push_str(segment);
        }
        built.push('/');
        check_key_bounds(&built)?;
        Ok(RegisterPrefix(built, self))
    }

    /// Whether `key` stands under this family, in some scope.
    fn names(self, key: &str) -> bool {
        let (before_scope, after_scope) = RegisterNamespace::Family(self).path_parts();
        key_step::scope_end(key.as_bytes(), before_scope.as_bytes(), after_scope.as_bytes())
            .and_then(|end| key.get(before_scope.len()..end)).is_some_and(valid_component)
    }

    fn base(self, scope: &str) -> Result<String> {
        check_component(scope)?;
        check_component(self.owner.as_str())?;
        check_component(self.family)?;
        let (before_scope, after_scope) = RegisterNamespace::Family(self).path_parts();
        let base = format!("{before_scope}{scope}{after_scope}");
        check_key_bounds(&base)?;
        Ok(base)
    }
}

/// The physical, unqualified register namespace before choosing a scope name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegisterNamespace {
    Scope(ScopeKind),
    Class(GrantClass),
    Family(RegisterFamily),
}

impl RegisterNamespace {
    pub const ROOT: &'static str = "rtdb";

    pub const fn scope_kind(self) -> ScopeKind {
        match self {
            Self::Scope(kind) => kind,
            Self::Class(class) => class.scope_kind(),
            Self::Family(family) => family.scope_kind(),
        }
    }

    /// Literal text before and after the validated scope name, excluding the provider mount.
    pub fn path_parts(self) -> (String, String) {
        let head = format!("{}/{}/", Self::ROOT, self.scope_kind());
        let tail = match self {
            Self::Scope(_) => String::new(),
            Self::Class(class) => format!("/{class}"),
            Self::Family(family) => format!("/{}/{}/{}", family.grant_class(), family.owner(), family.family()),
        };
        (head, tail)
    }
}

/// One validated key produced by [`RegisterFamily::key`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterKey(String, RegisterFamily);

impl RegisterKey {
    pub fn as_str(&self) -> &str { &self.0 }
    pub fn into_string(self) -> String { self.0 }
}

impl AsRef<str> for RegisterKey {
    fn as_ref(&self) -> &str { self.as_str() }
}

impl fmt::Display for RegisterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
}

/// How long a storage request can still land after the process that sent it gave up or lost its authority. The store runs
/// each request in a task of its own, so giving up does not stop it. Google Cloud Storage and Azure end one after 120 s
/// (`REQUEST_TIMEOUT`).
pub const REQUEST_IN_FLIGHT: Duration = Duration::from_secs(180);

/// One validated listing prefix produced by [`RegisterFamily::prefix`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterPrefix(String, RegisterFamily);

impl RegisterPrefix {
    pub fn as_str(&self) -> &str { &self.0 }
    pub fn into_string(self) -> String { self.0 }
}

impl AsRef<str> for RegisterPrefix {
    fn as_ref(&self) -> &str { self.as_str() }
}

impl fmt::Display for RegisterPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
}

/// Non-nil 128-bit identity of one logical register mutation.
///
/// Every ordinary register write carries a fresh `WriteId` inside its stored envelope so that
/// content-tagged object stores (such as S3 single-part `PutObject` MD5 ETags) assign a distinct
/// tag even when a register revisits an earlier value (`A -> B -> A`), is deleted and recreated
/// with identical bytes, or restores an earlier value. Retrying a single ambiguous mutation keeps
/// its `WriteId` fixed across sends ([`PreparedWrite`]); every new logical mutation draws a fresh
/// `WriteId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriteId(uuid::Uuid);

impl WriteId {
    /// Mints a fresh non-nil 128-bit random write identity.
    pub fn fresh() -> Self {
        let mut id = uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
        while id.is_nil() {
            id = uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
        }
        Self(id)
    }

    /// Wraps `id`, refusing the nil UUID.
    pub fn from_uuid(id: uuid::Uuid) -> Option<Self> {
        is_non_nil_bytes(id.as_bytes()).then_some(Self(id))
    }

    pub const fn as_uuid(self) -> uuid::Uuid {
        self.0
    }

    /// A fresh identity that differs from the one it takes the place of.
    fn after(replaced: Self) -> Self {
        let mut write = Self::fresh();
        while write == replaced {
            write = Self::fresh();
        }
        write
    }
}

impl fmt::Display for WriteId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for WriteId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WriteId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let id = uuid::Uuid::deserialize(deserializer)?;
        Self::from_uuid(id).ok_or_else(|| serde::de::Error::custom("register write identity must not be nil"))
    }
}

/// A register value as read, paired with the tag a CAS or tagged delete expects.
///
/// `G` is another kind of tag where a value is no record of its own, but a part of one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tagged<T, G = Tag> {
    pub value: T,
    pub tag: G,
}

/// A register value as read, paired with both its tag and its stored [`WriteId`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identified<T> {
    pub value: T,
    pub tag: Tag,
    pub write: WriteId,
}

impl<T> Identified<T> {
    pub fn into_tagged(self) -> Tagged<T> {
        Tagged { value: self.value, tag: self.tag }
    }

    pub fn as_precondition(&self) -> WritePrecondition {
        WritePrecondition::Matches { tag: self.tag.clone(), write: self.write }
    }
}

/// One read of one register: its key, the value it held and the tag that names that value.
///
/// Only [`Register::observe`] forms one, and [`Register::replace_observed`] writes at its key and tag. A decision made from
/// [`value`](Self::value) is therefore installed over exactly the value it was made from, or not at all: no caller can join
/// a value to the tag of another read.
#[derive(Debug)]
pub struct Observed<T> {
    key: RegisterKey,
    held: Option<Tagged<T>>,
}

impl<T> Observed<T> {
    /// The exact key and family used to decode this read.
    pub fn key(&self) -> &RegisterKey { &self.key }

    /// The value the register held, or `None` where it held none.
    pub fn value(&self) -> Option<&T> { self.held.as_ref().map(|held| &held.value) }

    /// The value and its tag, once nothing is left to write over them.
    pub fn into_held(self) -> Option<Tagged<T>> { self.held }
}

/// Result of a conditional tag-checked read carrying the stored [`WriteId`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdentifiedRead<T> {
    Missing,
    Unchanged,
    Changed(Identified<T>),
}

/// Precondition bound to one [`PreparedWrite`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WritePrecondition {
    /// Create only when the key is absent (`If-None-Match: *`).
    Absent,
    /// Replace only when the key still holds this exact observed write (`If-Match: tag`).
    Matches { tag: Tag, write: WriteId },
}

/// One prepared logical register mutation with a fixed [`WriteId`] and encoded envelope bytes.
///
/// Retrying an ambiguous send of the *same* logical mutation reuses this `PreparedWrite` so its
/// write identity and serialized bytes stay constant across sends, while [`MutationSends`] latches
/// doubt on `OUTCOME_UNKNOWN` so a subsequent `Conflict` or refusal never falsely claims
/// non-application. Every *new* logical mutation must be prepared anew to draw a fresh [`WriteId`].
pub struct PreparedWrite<T> {
    key: RegisterKey,
    precondition: WritePrecondition,
    write: WriteId,
    bytes: Bytes,
    sends: MutationSends,
    _value: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for PreparedWrite<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedWrite")
            .field("key", &self.key)
            .field("precondition", &self.precondition)
            .field("write", &self.write)
            .field("bytes_len", &self.bytes.len())
            .field("in_doubt", &self.sends.in_doubt())
            .finish()
    }
}

impl<T> PreparedWrite<T> {
    pub fn key(&self) -> &RegisterKey { &self.key }
    pub fn family(&self) -> RegisterFamily { self.key.1 }
    pub fn precondition(&self) -> &WritePrecondition { &self.precondition }
    pub const fn write_id(&self) -> WriteId { self.write }
    pub fn bytes(&self) -> &Bytes { &self.bytes }
    pub const fn in_doubt(&self) -> bool { self.sends.in_doubt() }

    /// Classifies a fresh observation of this register against this prepared write by delegating
    /// to [`logkeeper_law::settle_tagged_mutation`], preserving the observed [`Identified<T>`]
    /// payload.
    ///
    /// Settlement keys on [`WriteId`] (never payload equality), so a concurrent overwrite back to
    /// identical bytes (`A -> B -> A`) settles [`WriteSettlement::Unknown`], never
    /// [`WriteSettlement::Applied`].
    pub fn settle_observed(&self, observed: Option<Identified<T>>) -> WriteSettlement<T> {
        let identity = observed.as_ref().map(|current| (&current.tag, current.write));
        let settlement = settle_identified(self.key.1.write_discipline(), &self.precondition, self.write, identity);
        match proved(verdict(settlement), observed) {
            Standing::Applied(current) => WriteSettlement::Applied(current),
            Standing::NotApplied(observed) => WriteSettlement::NotApplied(observed),
            Standing::Pending(observed) => WriteSettlement::Pending(observed),
            Standing::Unknown(observed) => WriteSettlement::Unknown(observed),
        }
    }
}

/// Settles one identified conditional mutation against a fresh read-back of its key by delegating to
/// [`logkeeper_law::settle_tagged_mutation`].
///
/// `write` is the mutation's own [`WriteId`], stored inside the bytes it schedules; `observed` is the provider tag and
/// stored [`WriteId`] a read-back found, or `None` for an absent key. The verdict depends only on these identities,
/// never on payload equality, so any store that keeps the write identity inside its stored bytes settles by this one
/// law whether or not it is a [`RegisterSpace`].
pub fn settle_identified(
    discipline: WriteDiscipline, precondition: &WritePrecondition, write: WriteId, observed: Option<(&Tag, WriteId)>,
) -> TaggedSettlement {
    let (is_create, predecessor_matches) = match precondition {
        WritePrecondition::Absent => (true, false),
        WritePrecondition::Matches { tag, write: predecessor } => (
            false,
            observed.is_some_and(|(current, held)| same_record(current == tag, held == *predecessor)),
        ),
    };
    settle_tagged_mutation(
        is_create,
        discipline.allows_replace(),
        discipline.allows_delete(),
        observed.is_some(),
        observed.is_some_and(|(_, held)| held == write),
        predecessor_matches,
    )
}

/// Outcome of one send of a [`PreparedWrite`], honoring [`MutationSends`] (`in_doubt`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    /// This send applied and installed `PreparedWrite::write_id()` under the returned `Tag`.
    Applied(Tag),
    /// Definite refusal: no earlier send of this `PreparedWrite` was unknown, and the provider
    /// refused the precondition (`412` / `404`), proving this mutation did not apply.
    NotApplied,
    /// Unknown outcome: either this send returned `OUTCOME_UNKNOWN`, or an earlier send of this
    /// `PreparedWrite` was already in doubt so a later `Conflict` or refusal cannot prove
    /// non-application. Call [`Register::settle`] to classify against a fresh read.
    Unknown,
}

/// Settlement of an unknown [`PreparedWrite`] against a fresh observation of the register.
#[derive(Clone, Debug, PartialEq)]
pub enum WriteSettlement<T> {
    /// The register holds `PreparedWrite::write_id()`: this mutation definitely applied.
    Applied(Identified<T>),
    /// Definite non-application: provable only for [`WriteDiscipline::CreateOnly`] when a distinct
    /// [`WriteId`] occupies the key.
    NotApplied(Option<Identified<T>>),
    /// The mutation had not applied as of this observation: either the exact predecessor
    /// `(tag, write)` is still stored (which cannot recur after any mutation), or a non-deletable
    /// family (`CreateOnly` / `Cas`) is still absent. While `in_doubt`, an earlier in-flight send
    /// may still arrive ([`Self::law_outcome`] is `Pending`): resending this exact
    /// [`PreparedWrite`] is sound under single-send conditional-write atomicity, whereas
    /// concluding non-application or issuing a different write requires a provider fence proving
    /// no earlier send can still land.
    Pending(Option<Identified<T>>),
    /// Indistinguishable from read-back alone: the mutation may have applied and been overwritten
    /// or deleted, or another writer may have won first.
    Unknown(Option<Identified<T>>),
}

impl<T> WriteSettlement<T> {
    /// Projects this payload-carrying settlement to its scalar [`TaggedSettlement`] verdict.
    pub const fn tagged(&self) -> TaggedSettlement {
        match self {
            Self::Applied(_) => TaggedSettlement::Landed,
            Self::NotApplied(_) => TaggedSettlement::Lost,
            Self::Pending(_) => TaggedSettlement::Resend,
            Self::Unknown(_) => TaggedSettlement::Superseded,
        }
    }

    /// Projects this settlement to its verdict in Logkeeper's shared settlement order
    /// ([`logkeeper_law::Verdict`] over [`logkeeper_law::CasDecision`]) via
    /// [`settled_tagged_write`]: `Applied` is `Decided(Won)`, `NotApplied` is `Decided(Lost)`, and
    /// both `Pending` and `Unknown` stay `Pending`.
    pub fn law_outcome(&self) -> logkeeper_law::Verdict<logkeeper_law::CasDecision> {
        settled_tagged_write(self.tagged())
    }
}

/// One prepared conditional tagged delete bound to an exact observed `(tag, write)` identity.
///
/// Retrying an ambiguous send of the *same* logical delete reuses this `PreparedDelete` so the
/// target `(tag, write)` stays constant and [`MutationSends`] latches doubt across sends.
/// Settling against a fresh observation delegates to [`logkeeper_law::settle_tagged_delete`]: a
/// peer's delete-and-recreate installs a fresh [`WriteId`], so read-back classifies it as
/// [`DeleteSettlement::Superseded`], never [`DeleteSettlement::Pending`].
#[derive(Debug)]
pub struct PreparedDelete {
    key: RegisterKey,
    target_tag: Tag,
    target_write: WriteId,
    sends: MutationSends,
}

impl PreparedDelete {
    pub fn key(&self) -> &RegisterKey { &self.key }
    pub fn family(&self) -> RegisterFamily { self.key.1 }
    pub fn target_tag(&self) -> &Tag { &self.target_tag }
    pub const fn target_write(&self) -> WriteId { self.target_write }
    pub const fn in_doubt(&self) -> bool { self.sends.in_doubt() }

    /// Classifies a fresh observation of this register against this prepared delete by delegating
    /// to [`logkeeper_law::settle_tagged_delete`], preserving the observed [`Identified<T>`]
    /// payload when present.
    pub fn settle_observed<T>(&self, observed: Option<Identified<T>>) -> DeleteSettlement<T> {
        let same = observed.as_ref().map(|current| {
            same_record(current.tag == self.target_tag, current.write == self.target_write)
        });
        let proof = match settle_tagged_delete(same) {
            logkeeper_law::DeleteSettlement::Resend => DeleteProof::Resend,
            logkeeper_law::DeleteSettlement::Absent => DeleteProof::Absent,
            logkeeper_law::DeleteSettlement::Superseded => DeleteProof::Superseded,
        };
        match delete_proved(proof, observed) {
            DeleteStanding::Pending(current) => DeleteSettlement::Pending(current),
            DeleteStanding::Absent => DeleteSettlement::Absent,
            DeleteStanding::Superseded(current) => DeleteSettlement::Superseded(current),
        }
    }
}

/// Outcome of one send of a [`PreparedDelete`], honoring [`MutationSends`] (`in_doubt`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteSendOutcome {
    /// This send matched `target_tag` and removed the object.
    Deleted,
    /// The object is absent (`404` / `NotFound`). The post-state is absent, though without extra
    /// history it is unknown whether an earlier in-doubt send of this delete or a rival transition
    /// (`target -> B -> deleted`) removed it.
    Absent,
    /// Definite refusal: no earlier send of this `PreparedDelete` was in doubt, and the provider
    /// refused the tag precondition (`412`), proving this delete removed nothing.
    Conflict,
    /// Unknown outcome: either this send answered `OUTCOME_UNKNOWN`, or an earlier send was
    /// already in doubt so a later `Conflict` or provider error cannot rule out an intervening
    /// delete-and-recreate. Call [`RemovableRegister::settle_delete`] to classify against a fresh read.
    Unknown,
}

/// Settlement of an unknown [`PreparedDelete`] against a fresh observation of the register,
/// carrying the observed [`Identified<T>`] payload where present.
#[derive(Clone, Debug, PartialEq)]
pub enum DeleteSettlement<T> {
    /// The exact observed `(tag, write)` targeted by this delete still stands: the delete had not
    /// landed as of this observation, though while `in_doubt` an earlier send may still arrive.
    /// Resending this exact [`PreparedDelete`] targets only `(tag, write)`.
    Pending(Identified<T>),
    /// The key is absent now. The post-state is absent, though without extra history it is unknown
    /// whether this delete or a rival transition (`target -> B -> deleted`) removed it.
    Absent,
    /// Another `(tag, write)` now occupies the key (for example, this delete landed and a peer
    /// recreated the key with a fresh `WriteId`, or a rival replaced `target` first). Outcome
    /// stays unknown and must never be resent.
    Superseded(Identified<T>),
}

impl<T> DeleteSettlement<T> {
    /// Projects this payload-carrying settlement to its scalar
    /// [`logkeeper_law::DeleteSettlement`] verdict.
    pub const fn law(&self) -> logkeeper_law::DeleteSettlement {
        match self {
            Self::Pending(_) => logkeeper_law::DeleteSettlement::Resend,
            Self::Absent => logkeeper_law::DeleteSettlement::Absent,
            Self::Superseded(_) => logkeeper_law::DeleteSettlement::Superseded,
        }
    }
}

/// Outcome of a conditional register write: a create on absence or a replace under the observed tag. `G` as in [`Tagged`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CasOutcome<G = Tag> {
    /// The write landed; the register now holds the written value under this tag.
    Applied(G),
    /// The register was occupied (create) or no longer held the observed tag (replace).
    Conflict,
}

impl<G> CasOutcome<G> {
    pub fn applied(self) -> Option<G> {
        match self {
            Self::Applied(tag) => Some(tag),
            Self::Conflict => None,
        }
    }
}

/// Result of a conditional tag-checked read.
#[derive(Clone, Debug, PartialEq)]
pub enum RegisterRead<T> {
    Missing,
    Unchanged,
    Changed(Tagged<T>),
}

/// The ending of an [`Register::exchange`] whose refusals are errors, from [`Exchanged::into_update`].
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateOutcome<T> {
    /// The CAS succeeded and installed `Tagged<T>`.
    Applied(Tagged<T>),
    /// The step kept the record, as it was read last.
    Unchanged(Option<Tagged<T>>),
    /// The bounded retry budget was exhausted under concurrent writers.
    Contended,
}

impl<T> UpdateOutcome<T> {
    /// Converts [`UpdateOutcome::Contended`] into a `Busy` anomaly.
    pub fn or_contended(self, key: &RegisterKey) -> Result<Option<Tagged<T>>> {
        match self {
            Self::Applied(tagged) => Ok(Some(tagged)),
            Self::Unchanged(existing) => Ok(existing),
            Self::Contended => Err(Anomaly::from_code(
                crate::errors::CONTENDED,
                format!("Register CAS contended on {key}"),
            )),
        }
    }
}

/// Where one record of the store stands, and how it is written.
#[derive(Clone, Copy, Debug)]
pub struct RecordPlace<'a> {
    pub key: &'a str,
    pub format: u32,
    /// It decides what a read-back proves of a write whose answer was lost.
    pub discipline: WriteDiscipline,
}

/// How one [`Register::exchange`] ended. The caller answers each case, a write without an answer too.
#[must_use]
#[derive(Clone, Debug, PartialEq)]
pub enum Exchanged<T, R> {
    /// The value that the step gave stands in the record that it judged.
    Written(Tagged<T>),
    /// The step kept the record. This is the reading it was shown.
    Kept(Option<Tagged<T>>),
    /// The step refused, and this exchange wrote nothing.
    Refused(R),
    /// The record changed under every attempt, and this exchange wrote nothing.
    Contended,
    /// The write has no answer, and a read-back does not settle it. It may have landed, or may land yet. Nobody may be told
    /// that it did not. [`unsettled`] is the anomaly that says so.
    Unsettled,
}

/// How one [`Register::edit_numbered`] ended.
#[must_use]
#[derive(Clone, Debug, PartialEq)]
pub enum NumberedEdit<T> {
    /// The edit stands in this record, from this call or from an earlier one that said the same.
    Recorded(T),
    /// The record does not stand at the number that the caller saw. This is what stands.
    Moved(Option<T>),
}

impl<T> Exchanged<T, Anomaly> {
    /// The ending as an [`UpdateOutcome`]. A refusal is the step's error, and an unsettled write is an `OUTCOME_UNKNOWN` error.
    pub fn into_update(self, key: &RegisterKey) -> Result<UpdateOutcome<T>> {
        match self {
            Self::Written(written) => Ok(UpdateOutcome::Applied(written)),
            Self::Kept(held) => Ok(UpdateOutcome::Unchanged(held)),
            Self::Refused(refusal) => Err(refusal),
            Self::Contended => Ok(UpdateOutcome::Contended),
            Self::Unsettled => Err(unsettled(key.as_str())),
        }
    }
}

/// The anomaly of a write that may have landed.
pub fn unsettled(key: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::OUTCOME_UNKNOWN, format!("{key} register update outcome is unsettled"))
}

/// The verdict of Logkeeper's law, as [`proved`] takes it.
const fn verdict(settlement: TaggedSettlement) -> Proof {
    match settlement {
        TaggedSettlement::Landed => Proof::Landed,
        TaggedSettlement::Lost => Proof::Lost,
        TaggedSettlement::Resend => Proof::Resend,
        TaggedSettlement::Superseded => Proof::Superseded,
    }
}

/// What the settlement law says of a write whose answer was lost, once the record was read back at `shown`.
fn settled_landing(settlement: TaggedSettlement, shown: Option<Tag>) -> Landing<Tag> {
    match answer_settled_landing(verdict(settlement), shown) {
        SettledLanding::Landed(tag) => Landing::Landed(tag),
        SettledLanding::NotLanded => Landing::NotLanded,
        SettledLanding::Unknown => Landing::Unknown,
    }
}

/// What came back for one conditional write.
fn written(reply: Result<CasOutcome>) -> Answer<Tag, Anomaly> {
    match reply {
        Ok(outcome) => cas_reply_answer(outcome.applied()),
        Err(error) => unwritten(error),
    }
}

/// What came back for one tagged deletion. A missing record is as gone as a deleted one.
fn removed(reply: Result<DeleteOutcome>) -> Answer<DeleteSendOutcome, Anomaly> {
    match reply {
        Ok(outcome) => {
            let raw = match outcome {
                DeleteOutcome::Deleted => DeleteReply::Deleted,
                DeleteOutcome::Missing => DeleteReply::Missing,
                DeleteOutcome::Conflict => DeleteReply::Conflict,
            };
            match delete_reply_answer::<Anomaly>(raw) {
                Answer::Done(DeleteDone::Deleted) => Answer::Done(DeleteSendOutcome::Deleted),
                Answer::Done(DeleteDone::Absent) => Answer::Done(DeleteSendOutcome::Absent),
                Answer::Refused => Answer::Refused,
                Answer::Unanswered => Answer::Unanswered,
                Answer::Failed(error) => Answer::Failed(error),
            }
        }
        Err(error) => unwritten(error),
    }
}

fn unwritten<D>(error: Anomaly) -> Answer<D, Anomaly> {
    unwritten_answer(is_outcome_unknown(&error), error)
}

/// The answer as Logkeeper's latch counts it.
fn sent<D>(answer: &Answer<D, Anomaly>) -> Sent {
    match answer.send_kind() {
        SendKind::Unknown => Sent::Unknown,
        SendKind::Committed => Sent::Committed,
        SendKind::Refused => Sent::Refused,
    }
}

/// The error of a read-back that failed. It takes no doubt away: where the mutation has no answer, it still has none.
fn unread(error: Anomaly, in_doubt: bool, mutation: fmt::Arguments<'_>) -> Anomaly {
    let why = error.to_string();
    match told(Answer::<(), _>::Failed(error), in_doubt) {
        Told::Failed(error) => error,
        Told::Done(_) | Told::NotDone | Told::Unknown => Anomaly::from_code(
            crate::errors::OUTCOME_UNKNOWN, format!("Read-back to settle ambiguous register {mutation} failed: {why}"),
        ),
    }
}

/// One send of a proposal: what it replaces, its own identity, and the bytes that carry both.
struct Offer {
    precondition: WritePrecondition,
    write: WriteId,
    bytes: Bytes,
}

impl Offer {
    fn of<T: Serialize>(place: RecordPlace<'_>, proposal: &Proposal<T, Identified<T>>) -> Result<Self> {
        let (precondition, write) = match proposal.over() {
            None => (WritePrecondition::Absent, WriteId::fresh()),
            Some(held) => {
                check_replace(place.discipline)?;
                (held.as_precondition(), WriteId::after(held.write))
            }
        };
        let bytes = Bytes::from(encode_envelope_with_id(place.format, write, proposal.next())?);
        Ok(Self { precondition, write, bytes })
    }
}

fn check_replace(discipline: WriteDiscipline) -> Result<()> {
    if discipline.allows_replace() {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::WRITE_DISCIPLINE, "Register family prohibits replacement"))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    format: u32,
    write: WriteId,
    value: T,
}

/// Encodes `value` inside the versioned register envelope with a fresh [`WriteId`].
pub fn encode_envelope<T: Serialize>(format: u32, value: &T) -> Result<Vec<u8>> {
    encode_envelope_with_id(format, WriteId::fresh(), value)
}

/// Encodes `value` inside the versioned register envelope under the caller-supplied [`WriteId`].
///
/// Used by [`PreparedWrite`] so retries of one ambiguous mutation send identical bytes and a
/// single stable write identity, while every new mutation draws [`WriteId::fresh`].
pub fn encode_envelope_with_id<T: Serialize>(format: u32, write: WriteId, value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Envelope { format, write, value })
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))
}

/// Decodes `bytes` from the register envelope, refusing any format other than `expected` and any
/// missing or nil [`WriteId`], returning `(value, write)`.
pub fn decode_envelope_with_id<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<(T, WriteId)> {
    #[derive(Deserialize)]
    struct FormatHeader {
        format: u32,
    }
    let header: FormatHeader = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
    if !format_matches(header.format, expected) {
        return Err(Anomaly::from_code(
            crate::errors::FORMAT_UNSUPPORTED,
            format!("Register format {} is not readable here", header.format),
        ));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
    Ok((envelope.value, envelope.write))
}

/// Decodes `bytes` from the register envelope, refusing any format other than `expected` and any
/// missing or nil [`WriteId`].
pub fn decode_envelope<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    decode_envelope_with_id(expected, bytes).map(|(value, _)| value)
}

/// Checks one path component for register key safety.
pub fn check_component(component: &str) -> Result<()> {
    if valid_component(component) {
        Ok(())
    } else {
        Err(invalid_key(component))
    }
}

fn valid_component(component: &str) -> bool {
    ObjectKey::valid_component(component)
        && key_step::is_plain(component.as_bytes())
}

fn check_key_bounds(key: &str) -> Result<()> {
    if key_step::fits(key.len()) { Ok(()) } else { Err(invalid_key(key)) }
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::KEY, format!("Not a register key: {key:?}"))
}

fn register_object_key(key: &str) -> Result<ObjectKey> {
    check_key_bounds(key)?;
    if !key.split('/').all(valid_component) {
        return Err(invalid_key(key));
    }
    ObjectKey::new(key).map_err(|_| invalid_key(key))
}

fn read_error(error: Error) -> Anomaly {
    match error {
        Error::Io { .. } => Anomaly::from_code(crate::errors::STORE, error.to_string()),
        Error::Remote { .. } => Anomaly::from_code(crate::errors::S3, error.to_string()),
        _ => error.into(),
    }
}

fn write_error(error: Error) -> Anomaly {
    if error.is_unknown_write() {
        Anomaly::from_code(crate::errors::OUTCOME_UNKNOWN, error.to_string())
    } else {
        error.into()
    }
}

pub(crate) fn is_outcome_unknown(error: &Anomaly) -> bool {
    error.is(&rtdb_value::error::Kind::Unavailable(
        rtdb_value::error::UnavailableKind::OutcomeUnknown,
    ))
}

/// The registers of one provider [`RegisterSpace`] (Pass L §3.1, §3.2): every write is a create-only `create` or a
/// tag-CAS `replace`, every removal a tagged delete, and register keys and provider errors map to register anomalies.
#[derive(Clone)]
pub struct RegisterStore {
    space: RegisterSpace,
    context: ReadContextSource,
}

impl RegisterStore {
    pub fn new(space: RegisterSpace) -> Self {
        Self { space, context: ReadContextSource::fixed(ReadContext::foreground()) }
    }

    /// Carries the caller's read authority, cancellation and I/O class into register reads and scans.
    pub fn with_read_context(mut self, context: ReadContextSource) -> Self {
        self.context = self.context.overlay(&context);
        self
    }

    /// The registers of a fresh in-memory provider leaf.
    #[allow(clippy::expect_used, reason = "A memory leaf has fixed facts, and its provider probe accepts them at the root.")]
    pub fn in_memory() -> Self {
        let (opened, _) = MemoryBlobStore::new("registers")
            .open_with_retirement(&StorageRoot::root())
            .expect("an in-memory provider leaf opens at the storage root");
        Self::new(opened.registers)
    }

    /// The provider register space the registers live in.
    pub fn space(&self) -> &RegisterSpace { &self.space }

    pub fn family<T>(&self, family: RegisterFamily) -> Register<T> {
        Register::new(self.clone(), family)
    }

    pub fn removable<T>(&self, family: RemovableFamily) -> RemovableRegister<T> {
        RemovableRegister::new(self.clone(), family)
    }

    pub async fn get_tagged(&self, key: &str) -> Result<Option<(Bytes, Tag)>> {
        let held = self.space.get_tagged(&register_object_key(key)?, &self.context.current()).await.map_err(read_error)?;
        Ok(held.map(|(bytes, tag)| (bytes, Tag::answered(key, tag))))
    }

    /// Reads the register of `known` again, unless it still holds that write.
    pub async fn read_tagged(&self, known: &Tag) -> Result<RegisterRead<Bytes>> {
        let key = known.key();
        if rtdb_effects::buggify!("store::revalidate_without_conditional_get") {
            return Ok(match self.get_tagged(key).await? {
                Some((_, tag)) if &tag == known => RegisterRead::Unchanged,
                Some((value, tag)) => RegisterRead::Changed(Tagged { value, tag }),
                None => RegisterRead::Missing,
            });
        }
        let read = self.space.get_if_changed(&register_object_key(key)?, known.object(), &self.context.current()).await;
        Ok(match read.map_err(read_error)? {
            TaggedObject::Missing => RegisterRead::Missing,
            TaggedObject::Unchanged => RegisterRead::Unchanged,
            TaggedObject::Changed(value, tag) => RegisterRead::Changed(Tagged { value, tag: Tag::answered(key, tag) }),
        })
    }

    /// Creates the register only where the key holds none: a second writer loses even with the same bytes.
    pub async fn create(&self, key: &str, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        let created = self.space.create(&register_object_key(key)?, bytes.into()).await.map_err(write_error)?;
        Ok(match created {
            CreateOutcome::Created(tag) => CasOutcome::Applied(Tag::answered(key, tag)),
            CreateOutcome::Occupied => CasOutcome::Conflict,
        })
    }

    /// Writes where the register still stands as `expected`: a create over nothing, a replace over a held write.
    pub async fn cas(&self, expected: Expected<'_>, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        match expected.standing() {
            tag::Standing::Absent(key) => self.create(key, bytes).await,
            tag::Standing::Held(tag) => self.replace(tag, bytes).await,
        }
    }

    /// Replaces the value the register of `tag` holds under it.
    async fn replace(&self, tag: &Tag, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        let replaced = self.space.replace(&register_object_key(tag.key())?, tag.object(), bytes.into()).await.map_err(write_error)?;
        Ok(match replaced {
            ReplaceOutcome::Replaced(next) => CasOutcome::Applied(Tag::answered(tag.key(), next)),
            ReplaceOutcome::Conflict => CasOutcome::Conflict,
        })
    }

    /// Changes the record at `place` by the rule of `step`, which sees each reading and nothing else.
    ///
    /// The step runs once for each reading. A write goes out over exactly the reading that the step was shown. One that did
    /// not land is judged again over a new reading, as `attempts` allows. One whose answer was lost is read back and settled
    /// by its [`WriteId`], and [`Exchanged::Unsettled`] says that this could not tell. An error says that this exchange wrote
    /// nothing: a read failed before any write, or the store refused one.
    pub async fn exchange<T: Serialize + DeserializeOwned, R>(
        &self, place: RecordPlace<'_>, attempts: Attempts, mut step: impl FnMut(Option<&T>) -> Ruling<T, R>,
    ) -> Result<Exchanged<T, R>> {
        let mut rounds = Rounds::begin(attempts);
        loop {
            match self.exchange_round(place, &mut rounds, &mut step).await? {
                std::ops::ControlFlow::Break(done) => return Ok(done),
                std::ops::ControlFlow::Continue(pause_micros) => {
                    tokio::time::sleep(Duration::from_micros(pause_micros)).await;
                }
            }
        }
    }

    async fn exchange_round<T: Serialize + DeserializeOwned, R>(
        &self, place: RecordPlace<'_>, rounds: &mut Rounds, step: &mut impl FnMut(Option<&T>) -> Ruling<T, R>,
    ) -> Result<std::ops::ControlFlow<Exchanged<T, R>, u64>> {
        let held = self.read_record::<T>(place).await?;
        let proposal = match judge(held, |held: Option<&Identified<T>>| step(held.map(|held| &held.value))) {
            Judged::Kept(held) => {
                return Ok(std::ops::ControlFlow::Break(Exchanged::Kept(held.map(Identified::into_tagged))));
            }
            Judged::Refused(refusal) => return Ok(std::ops::ControlFlow::Break(Exchanged::Refused(refusal))),
            Judged::Write(proposal) => proposal,
        };
        let offer = Offer::of(place, &proposal)?;
        if rtdb_effects::buggify!("store::race_prepared_cas") {
            rtdb_effects::yield_now().await;
        }
        let landing = self.offer::<T>(place, offer).await?;
        Ok(match proposal.answered(landing, rounds) {
            After::Written { value, at } => std::ops::ControlFlow::Break(Exchanged::Written(Tagged { value, tag: at })),
            After::JudgeAgain { pause_micros } => std::ops::ControlFlow::Continue(pause_micros),
            After::Contended => std::ops::ControlFlow::Break(Exchanged::Contended),
            After::Unsettled => std::ops::ControlFlow::Break(Exchanged::Unsettled),
        })
    }

    async fn read_record<T: DeserializeOwned>(&self, place: RecordPlace<'_>) -> Result<Option<Identified<T>>> {
        match self.get_tagged(place.key).await? {
            None => Ok(None),
            Some((bytes, tag)) => {
                let (value, write) = decode_envelope_with_id(place.format, &bytes)?;
                Ok(Some(Identified { value, tag, write }))
            }
        }
    }

    /// Sends one offer once, and says what became of it. An error says that it did not land.
    async fn offer<T: DeserializeOwned>(&self, place: RecordPlace<'_>, offer: Offer) -> Result<Landing<Tag>> {
        let Offer { precondition, write, bytes } = offer;
        let reply = match &precondition {
            WritePrecondition::Absent => self.create(place.key, bytes).await,
            WritePrecondition::Matches { tag, .. } => self.replace(tag, bytes).await,
        };
        if rtdb_effects::buggify!("store::delay_cas_ack") {
            rtdb_effects::yield_now().await;
        }
        // An offer is sent once, so no earlier send is in doubt.
        match told(written(reply), false) {
            Told::Done(tag) => Ok(Landing::Landed(tag)),
            Told::NotDone => Ok(Landing::NotLanded),
            Told::Unknown => Ok(self.settle_unknown_offer::<T>(place, &precondition, write).await),
            Told::Failed(error) => Err(error),
        }
    }

    async fn settle_unknown_offer<T: DeserializeOwned>(
        &self, place: RecordPlace<'_>, precondition: &WritePrecondition, write: WriteId,
    ) -> Landing<Tag> {
        if rtdb_effects::buggify!("store::delay_write_settlement") {
            rtdb_effects::yield_now().await;
        }
        // A read-back that fails leaves the write as unknown as it was.
        let Ok(shown) = self.read_record::<T>(place).await else { return Landing::Unknown };
        let shown = shown.map(|shown| (shown.tag, shown.write));
        let settlement = settle_identified(
            place.discipline, precondition, write, shown.as_ref().map(|(tag, write)| (tag, *write)),
        );
        settled_landing(settlement, shown.map(|(tag, _)| tag))
    }

    /// Removes the register's current value, or confirms it absent: a value replaced between the read and the tagged
    /// delete stands.
    pub async fn delete(&self, key: &RemovableKey) -> Result<()> { self.remove(&key.0).await }

    /// Removes the write of `tag`, where its register still holds it.
    pub async fn delete_tagged(&self, tag: &RemovableTag) -> Result<DeleteOutcome> { self.remove_tagged(&tag.0).await }

    async fn remove(&self, key: &str) -> Result<()> {
        if let Some((_, tag)) = self.get_tagged(key).await? {
            if rtdb_effects::buggify!("store::race_tagged_delete") {
                rtdb_effects::yield_now().await;
            }
            self.remove_tagged(&tag).await?;
        }
        Ok(())
    }

    async fn remove_tagged(&self, tag: &Tag) -> Result<DeleteOutcome> {
        self.space.delete_tagged(&register_object_key(tag.key())?, tag.object()).await.map_err(|error| match error {
            Error::Unsupported(message) => Anomaly::from_code(crate::errors::DELETE_VERSION, message),
            error => write_error(error),
        })
    }

    /// At most `limit` keys under `prefix` strictly after `after`, in key order, and at least one where one is left.
    ///
    /// Provider pages can be unordered, and one can be short although more keys follow. So this scans their native cursors
    /// once, to the end that the provider names. The page says that more follow because another key was found.
    pub async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Page<String>> {
        if let Some(after) = after {
            register_object_key(after)?;
        }
        let size = PageSize(limit);
        let found = self.collect_names(prefix, size.ask(), |key| {
            (key.starts_with(prefix) && after.is_none_or(|after| key > after)).then_some(key)
        }).await?;
        Ok(Page::cut(found, size))
    }

    /// At most `limit` names directly under the directory `prefix` (which ends in `/`) that hold a key below them, strictly
    /// after `after`, in name order, as [`Self::list`] gives keys. It scans the listing once and keeps the names of one page and
    /// the next, however many keys one holds.
    pub async fn list_directories(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Page<String>> {
        let size = PageSize(limit);
        let found = self.collect_names(prefix, size.ask(), |key| {
            let (name, _) = key.strip_prefix(prefix)?.split_once('/')?;
            after.is_none_or(|after| name > after).then_some(name)
        }).await?;
        Ok(Page::cut(found, size))
    }

    /// One provider page of the writes under the directory `prefix`, which ends in `/`, and where the listing goes on.
    pub async fn scan_page(
        &self, prefix: &str, continuation: Option<&ListContinuation>, limit: usize,
    ) -> Result<(Vec<Tag>, Option<ListContinuation>)> {
        let directory = register_object_key(prefix.trim_end_matches('/'))?;
        let page = self.space.list_page(Some(&directory), continuation, limit, &self.context.current())
            .await.map_err(read_error)?;
        if let Some(next) = &page.next { check_continuation(continuation, next)?; }
        let entries = page.entries.into_iter().filter(|entry| entry.key.as_str().starts_with(prefix))
            .map(|entry| {
                register_object_key(entry.key.as_str())?;
                Ok(Tag::answered(entry.key.as_str(), entry.tag))
            }).collect::<Result<Vec<_>>>()?;
        Ok((entries, page.next))
    }

    /// Lists every key under `prefix` in key order, forwarding each native cursor once.
    pub async fn list_all(&self, prefix: &str) -> Result<Vec<String>> {
        self.collect_names(prefix, usize::MAX, |key| key.starts_with(prefix).then_some(key)).await
    }

    /// The first `limit` names that `select` finds, out of all pages of the listing.
    async fn collect_names(
        &self, prefix: &str, limit: usize, select: impl for<'k> Fn(&'k str) -> Option<&'k str> + Send,
    ) -> Result<Vec<String>> {
        let directory = prefix.rsplit_once('/').map(|(directory, _)| register_object_key(directory)).transpose()?;
        let mut names = BTreeSet::new();
        let mut walk = ListingWalk::begin();
        let context = self.context.current();
        let page_limit = if rtdb_effects::buggify!("store::short_register_pages") {
            1
        } else {
            rtdb_blob::DEFAULT_LIST_PAGE_LIMIT
        };
        while let Some(after) = walk.asks() {
            let page = self.space.list_page(directory.as_ref(), after, page_limit, &context).await.map_err(read_error)?;
            for meta in page.entries {
                let key = meta.key.as_str();
                if let Some(name) = select(key) {
                    register_object_key(key)?;
                    names.insert(name.to_owned());
                    if names.len() > limit {
                        names.pop_last();
                    }
                }
            }
            walk.advance(page.next, directory.as_ref())
                .map_err(|error| Anomaly::from_code(crate::errors::STORE, error.to_string()))?;
        }
        Ok(names.into_iter().collect())
    }
}

/// [`ListingWalk::resume`] at the place that an earlier walk kept.
pub fn resume(from: Option<ListContinuation>) -> Result<ListingWalk> {
    ListingWalk::resume(from).map_err(|_| Anomaly::from_code(crate::errors::STORE, "The register listing did not advance"))
}

/// [`ListingWalk::advance`] over the directory `prefix`, which ends in `/`.
pub fn advance(walk: &mut ListingWalk, next: Option<ListContinuation>, prefix: &str) -> Result<()> {
    let directory = register_object_key(prefix.trim_end_matches('/'))?;
    walk.advance(next, Some(&directory)).map_err(|error| Anomaly::from_code(crate::errors::STORE, error.to_string()))
}

fn check_continuation(previous: Option<&ListContinuation>, next: &ListContinuation) -> Result<()> {
    if !key_step::continuation_advances(previous.map(|c| c.as_str().as_bytes()), next.as_str().as_bytes()) {
        return Err(Anomaly::from_code(crate::errors::STORE, "The register listing did not advance"));
    }
    Ok(())
}

fn other_family() -> Anomaly { Anomaly::from_code(crate::errors::KEY, "Register belongs to a different family") }

/// Passive typed register handle bound to one [`RegisterFamily`].
pub struct Register<T> {
    store: RegisterStore,
    family: RegisterFamily,
    _value: PhantomData<fn() -> T>,
}

impl<T> Clone for Register<T> {
    fn clone(&self) -> Self {
        Self::new(self.store.clone(), self.family)
    }
}

impl<T> Register<T> {
    pub fn new(store: RegisterStore, family: RegisterFamily) -> Self {
        Self { store, family, _value: PhantomData }
    }

    pub const fn family(&self) -> RegisterFamily { self.family }

    pub fn key(&self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        self.family.key(scope, suffix)
    }

    pub fn prefix(&self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        self.family.prefix(scope, suffix)
    }

    fn check_family(&self, family: RegisterFamily) -> Result<()> {
        if self.family != family {
            return Err(other_family());
        }
        Ok(())
    }

    /// The key of `tag`, which must be one of this family's. A tag names its key and no family.
    fn key_of(&self, tag: &Tag) -> Result<RegisterKey> {
        self.check_named(tag.key())?;
        Ok(RegisterKey(tag.key().to_owned(), self.family))
    }

    fn check_named(&self, key: &str) -> Result<()> {
        if self.family.names(key) { Ok(()) } else { Err(other_family()) }
    }

    fn place<'a>(&self, key: &'a RegisterKey) -> RecordPlace<'a> {
        RecordPlace { key: key.as_str(), format: self.family.format, discipline: self.family.write_discipline }
    }

    fn require_replace(&self) -> Result<()> {
        check_replace(self.family.write_discipline)
    }

    pub async fn list_all(&self, prefix: &RegisterPrefix) -> Result<Vec<String>> {
        self.check_family(prefix.1)?;
        self.store.list_all(prefix.as_str()).await
    }

    pub async fn list_page(&self, prefix: &RegisterPrefix, after: Option<&str>, limit: usize) -> Result<Page<String>> {
        self.check_family(prefix.1)?;
        self.store.list(prefix.as_str(), after, limit).await
    }

    /// Lists direct child register keys with the provider's coverage evidence.
    pub async fn list_children(
        &self, prefix: &RegisterPrefix, request: ChildRequest,
    ) -> Result<ChildPage<RegisterKey>> {
        self.check_family(prefix.1)?;
        let directory = register_object_key(prefix.as_str().trim_end_matches('/'))?;
        let ChildPage { keys, child_prefixes, mut unreadable, missing_names, tail } = self.store.space
            .list_children(&directory, request, &self.store.context.current()).await.map_err(read_error)?;
        let keys = keys.into_iter().filter_map(|key| {
            if key.as_str().strip_prefix(prefix.as_str()).is_some_and(valid_component) {
                Some(RegisterKey(key.to_string(), self.family))
            } else {
                unreadable += 1;
                None
            }
        }).collect();
        Ok(ChildPage { keys, child_prefixes, unreadable, missing_names, tail })
    }

    /// Scans one provider page in provider order, using its opaque continuation.
    pub async fn scan_page(
        &self, prefix: &RegisterPrefix, continuation: Option<&ListContinuation>, limit: usize,
    ) -> Result<(Vec<RegisterKey>, Option<ListContinuation>)> {
        self.check_family(prefix.1)?;
        let (entries, next) = self.store.scan_page(prefix.as_str(), continuation, limit).await?;
        Ok((entries.into_iter().map(|tag| RegisterKey(tag.key().to_owned(), self.family)).collect(), next))
    }
}

impl<T: DeserializeOwned> Register<T> {
    pub async fn read_identified(&self, key: &RegisterKey) -> Result<Option<Identified<T>>> {
        self.check_family(key.1)?;
        self.store.read_record(self.place(key)).await
    }

    pub async fn read(&self, key: &RegisterKey) -> Result<Option<Tagged<T>>> {
        Ok(self.read_identified(key).await?.map(Identified::into_tagged))
    }

    /// Reads the register for a decision that [`Self::replace_observed`] will install.
    pub async fn observe(&self, key: &RegisterKey) -> Result<Observed<T>> {
        Ok(Observed { key: key.clone(), held: self.read(key).await? })
    }

    pub async fn read_if_changed_identified(&self, known: &Tag) -> Result<IdentifiedRead<T>> {
        self.check_named(known.key())?;
        match self.store.read_tagged(known).await? {
            RegisterRead::Missing => Ok(IdentifiedRead::Missing),
            RegisterRead::Unchanged => Ok(IdentifiedRead::Unchanged),
            RegisterRead::Changed(Tagged { value: bytes, tag }) => {
                let (value, write) = decode_envelope_with_id(self.family.format, &bytes)?;
                Ok(IdentifiedRead::Changed(Identified { value, tag, write }))
            }
        }
    }

    pub async fn read_if_changed(&self, known: &Tag) -> Result<RegisterRead<T>> {
        Ok(match self.read_if_changed_identified(known).await? {
            IdentifiedRead::Missing => RegisterRead::Missing,
            IdentifiedRead::Unchanged => RegisterRead::Unchanged,
            IdentifiedRead::Changed(identified) => RegisterRead::Changed(identified.into_tagged()),
        })
    }

    /// Settles an ambiguous [`PreparedWrite`] by reading the register back and applying
    /// [`logkeeper_law::settle_tagged_mutation`] via [`PreparedWrite::settle_observed`].
    ///
    /// If `prepared.in_doubt()` is true and the read-back itself fails, the failure is converted
    /// into [`crate::errors::OUTCOME_UNKNOWN`] so an interrupted read-back never erases doubt.
    pub async fn settle(&self, prepared: &PreparedWrite<T>) -> Result<WriteSettlement<T>> {
        self.check_family(prepared.key.1)?;
        if rtdb_effects::buggify!("store::delay_write_settlement") {
            rtdb_effects::yield_now().await;
        }
        let observed = self.read_identified(&prepared.key).await
            .map_err(|error| unread(error, prepared.in_doubt(), format_args!("write on {}", prepared.key)))?;
        Ok(prepared.settle_observed(observed))
    }
}

/// A family whose declaration lets a register be deleted. Only [`removable_family!`](crate::removable_family) makes one.
#[derive(Clone, Copy)]
pub struct RemovableFamily(RegisterFamily);

impl RemovableFamily {
    /// Internal constructor used only by [`removable_family!`](crate::removable_family), which calls it while compiling.
    #[doc(hidden)]
    pub const fn __from_macro_family(family: RegisterFamily) -> Self {
        assert!(family.write_discipline.allows_delete(), "The declaration of this register family has no deletion");
        Self(family)
    }

    /// `key`, as a listing or a key builder gave it, for [`RegisterStore::delete`]. A key of another family is refused, also
    /// when that family can be deleted too, so what was decided about one kind of record deletes no other.
    pub fn removable_key(self, key: &str) -> Result<RemovableKey> {
        if self.0.names(key) { Ok(RemovableKey(key.to_owned())) } else { Err(invalid_key(key)) }
    }

    /// `tag`, for [`RegisterStore::delete_tagged`]. A tag of another family's record is refused as its key is.
    pub fn removable_tag(self, tag: &Tag) -> Result<RemovableTag> {
        self.removable_key(tag.key()).map(|_| RemovableTag(tag.clone()))
    }
}

/// The key of one register whose family is declared with deletion. [`RegisterStore`] deletes by this value and by no other.
/// It says that such a record can be deleted at all. Why this one goes now is for its owner to decide.
///
/// ```compile_fail,E0308
/// # async fn gone(store: rtdb_store::register::RegisterStore) {
/// store.delete("rtdb/pool/p/pool-mutable/doc/slot/a").await.unwrap();
/// # }
/// ```
///
/// ```compile_fail,E0423
/// let key = rtdb_store::register::RemovableKey("rtdb/pool/p/a".to_owned());
/// ```
#[derive(Debug, PartialEq, Eq)]
pub struct RemovableKey(String);

/// One write of a register whose family is declared with deletion.
#[derive(Debug, PartialEq, Eq)]
pub struct RemovableTag(Tag);

/// A directory of registers from before the families, whose keys no [`RegisterFamily`] builds. Its records can be deleted.
#[derive(Clone, Copy)]
pub struct RemovableRoot(&'static str);

impl RemovableRoot {
    /// Declares `directory`, which ends in `/`. For a `const`: a directory of the families does not compile there.
    pub const fn new(directory: &'static str) -> Self {
        let bytes = directory.as_bytes();
        assert!(key_step::has_trailing_slash(bytes), "A directory ends in a slash");
        assert!(!key_step::is_reserved_rtdb_root(bytes), "The families declare their own deletion");
        Self(directory)
    }

    pub fn removable_key(self, key: &str) -> Result<RemovableKey> {
        if key_step::has_proper_prefix(key.as_bytes(), self.0.as_bytes()) {
            Ok(RemovableKey(key.to_owned()))
        } else {
            Err(invalid_key(key))
        }
    }

    pub fn removable_tag(self, tag: &Tag) -> Result<RemovableTag> {
        self.removable_key(tag.key()).map(|_| RemovableTag(tag.clone()))
    }
}

/// The [`RemovableFamily`](crate::register::RemovableFamily) of a declaration. A family that is declared without deletion
/// does not compile here.
///
/// ```
/// use rtdb_store::register::{GrantClass, RegisterFamily, WriteDiscipline};
/// const KEPT: RegisterFamily = RegisterFamily::new(
///     GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, rtdb_store::register_owner!(persisted "doc"), "slot", 1,
/// );
/// let _ = rtdb_store::removable_family!(KEPT);
/// ```
///
/// ```compile_fail,E0080
/// use rtdb_store::register::{GrantClass, RegisterFamily, WriteDiscipline};
/// const KEPT: RegisterFamily = RegisterFamily::new(
///     GrantClass::PoolMutable, WriteDiscipline::Cas, rtdb_store::register_owner!(persisted "doc"), "slot", 1,
/// );
/// let _ = rtdb_store::removable_family!(KEPT);
/// ```
#[macro_export]
macro_rules! removable_family {
    ($family:expr) => {
        const { $crate::register::RemovableFamily::__from_macro_family($family) }
    };
}

/// A [`Register`] whose family is declared with deletion. The typed deletions are here and nowhere else.
pub struct RemovableRegister<T>(Register<T>);

impl<T> Clone for RemovableRegister<T> {
    fn clone(&self) -> Self { Self(self.0.clone()) }
}

impl<T> std::ops::Deref for RemovableRegister<T> {
    type Target = Register<T>;

    fn deref(&self) -> &Register<T> { &self.0 }
}

impl<T> RemovableRegister<T> {
    pub fn new(store: RegisterStore, family: RemovableFamily) -> Self { Self(Register::new(store, family.0)) }

    pub async fn delete(&self, key: &RegisterKey) -> Result<()> {
        self.check_family(key.1)?;
        self.store.remove(key.as_str()).await
    }

    /// Removes the write of `tag`, where its register still holds it.
    pub async fn delete_tagged(&self, tag: &Tag) -> Result<DeleteOutcome> {
        self.check_named(tag.key())?;
        self.store.remove_tagged(tag).await
    }

    /// Prepares one conditional tagged delete targeting `observed`'s exact `(tag, write)`.
    pub fn prepare_delete(&self, observed: &Identified<T>) -> Result<PreparedDelete> {
        Ok(PreparedDelete {
            key: self.key_of(&observed.tag)?,
            target_tag: observed.tag.clone(),
            target_write: observed.write,
            sends: MutationSends::default(),
        })
    }

    /// Sends one conditional tagged delete attempt for `prepared`.
    ///
    /// Cancellation while awaiting the provider or an `OUTCOME_UNKNOWN` failure latches `prepared.in_doubt() == true` via [`MutationSends`]
    /// and returns [`DeleteSendOutcome::Unknown`]. Once `in_doubt` is latched, a later `Conflict`
    /// or provider error stays [`DeleteSendOutcome::Unknown`] because an earlier send may have
    /// deleted the object and a peer may have recreated it; call [`Self::settle_delete`] to
    /// classify by read-back.
    pub async fn send_delete(&self, prepared: &mut PreparedDelete) -> Result<DeleteSendOutcome> {
        self.check_family(prepared.key.1)?;
        let doubt = prepared.sends.in_doubt();
        let pending = prepared.sends.begin();
        let answer = removed(self.store.remove_tagged(&prepared.target_tag).await);
        drop(pending.finish(sent(&answer)));
        match told(answer, doubt) {
            Told::Done(outcome) => Ok(outcome),
            Told::NotDone => Ok(DeleteSendOutcome::Conflict),
            Told::Unknown => Ok(DeleteSendOutcome::Unknown),
            Told::Failed(error) => Err(error),
        }
    }
}

impl<T: DeserializeOwned> RemovableRegister<T> {
    /// Settles an ambiguous [`PreparedDelete`] by reading the register back and applying
    /// [`logkeeper_law::settle_tagged_delete`] via [`PreparedDelete::settle_observed`].
    ///
    /// If `prepared.in_doubt()` is true and the read-back itself fails, the failure is converted
    /// into [`crate::errors::OUTCOME_UNKNOWN`] so an interrupted read-back never erases doubt.
    pub async fn settle_delete(&self, prepared: &PreparedDelete) -> Result<DeleteSettlement<T>> {
        self.check_family(prepared.key.1)?;
        let observed = self.read_identified(&prepared.key).await
            .map_err(|error| unread(error, prepared.in_doubt(), format_args!("delete on {}", prepared.key)))?;
        Ok(prepared.settle_observed(observed))
    }
}

impl<T: Serialize> Register<T> {
    /// Prepares one create-on-absence mutation with a fresh [`WriteId`].
    pub fn prepare_create(&self, key: &RegisterKey, value: &T) -> Result<PreparedWrite<T>> {
        self.check_family(key.1)?;
        let write = WriteId::fresh();
        let bytes = Bytes::from(encode_envelope_with_id(self.family.format, write, value)?);
        Ok(PreparedWrite {
            key: key.clone(),
            precondition: WritePrecondition::Absent,
            write,
            bytes,
            sends: MutationSends::default(),
            _value: PhantomData,
        })
    }

    /// Prepares one conditional replacement over `observed` with a fresh [`WriteId`] distinct from
    /// `observed.write`.
    pub fn prepare_replace(&self, observed: &Identified<T>, value: &T) -> Result<PreparedWrite<T>> {
        let key = self.key_of(&observed.tag)?;
        self.require_replace()?;
        let write = WriteId::after(observed.write);
        let bytes = Bytes::from(encode_envelope_with_id(self.family.format, write, value)?);
        Ok(PreparedWrite {
            key,
            precondition: observed.as_precondition(),
            write,
            bytes,
            sends: MutationSends::default(),
            _value: PhantomData,
        })
    }

    /// Sends one conditional write attempt for `prepared`.
    ///
    /// Cancellation while awaiting the provider or an `OUTCOME_UNKNOWN` failure latches `prepared.in_doubt() == true` via [`MutationSends`]
    /// and returns [`SendOutcome::Unknown`]. Once `in_doubt` is latched, any subsequent `Conflict`
    /// or provider error on a resend of the same `prepared` also stays [`SendOutcome::Unknown`]
    /// because an earlier send may have applied; call [`Self::settle`] to classify by read-back.
    pub async fn send(&self, prepared: &mut PreparedWrite<T>) -> Result<SendOutcome> {
        self.check_family(prepared.key.1)?;
        self.check_prepared_discipline(&prepared.precondition)?;
        let doubt = prepared.sends.in_doubt();
        let pending = prepared.sends.begin();
        let reply = self.dispatch_prepared(&prepared.key, &prepared.precondition, &prepared.bytes).await;
        let answer = written(reply);
        drop(pending.finish(sent(&answer)));
        told_send_outcome(told(answer, doubt))
    }

    fn check_prepared_discipline(&self, precondition: &WritePrecondition) -> Result<()> {
        if matches!(precondition, WritePrecondition::Matches { .. }) {
            self.require_replace()?;
        }
        Ok(())
    }

    async fn dispatch_prepared(&self, key: &RegisterKey, precondition: &WritePrecondition, bytes: &Bytes) -> Result<CasOutcome> {
        let reply = match precondition {
            WritePrecondition::Absent => self.store.create(key.as_str(), bytes.clone()).await,
            WritePrecondition::Matches { tag, .. } => self.store.replace(tag, bytes.clone()).await,
        };
        if rtdb_effects::buggify!("store::delay_cas_ack") {
            rtdb_effects::yield_now().await;
        }
        reply
    }

    /// Creates the register conditionally on absence with a fresh [`WriteId`].
    pub async fn create(&self, key: &RegisterKey, value: &T) -> Result<CasOutcome> {
        self.check_family(key.1)?;
        self.store.create(key.as_str(), encode_envelope(self.family.format, value)?).await
    }

    /// Writes `value` with a fresh [`WriteId`] where the register still stands as `expected`.
    pub async fn cas(&self, expected: Expected<'_>, value: &T) -> Result<CasOutcome> {
        self.check_named(expected.key())?;
        if matches!(expected.standing(), tag::Standing::Held(_)) {
            self.require_replace()?;
        }
        self.store.cas(expected, encode_envelope(self.family.format, value)?).await
    }

    /// Writes `value` over exactly what `observed` read: a create where it read nothing, a replace under its tag otherwise.
    pub async fn replace_observed(&self, observed: &Observed<T>, value: &T) -> Result<CasOutcome> {
        self.cas(Expected::at(&observed.key, observed.held.as_ref().map(|held| &held.tag))?, value).await
    }
}

impl<T: Serialize + DeserializeOwned> Register<T> {
    /// Changes the record under `key` by the rule of `step`: [`RegisterStore::exchange`] in this family.
    pub async fn exchange<R>(
        &self, key: &RegisterKey, attempts: Attempts, step: impl FnMut(Option<&T>) -> Ruling<T, R>,
    ) -> Result<Exchanged<T, R>> {
        self.check_family(key.1)?;
        self.store.exchange(self.place(key), attempts, step).await
    }

    /// Edits a record that carries the number of its last edit, by the rule of `numbered_edit::numbering`. The caller saw
    /// the number `seen`, and zero where it saw no record. `number_of` reads the number, `same` says that a held record has
    /// the content of this edit, and `next` makes the record at the number that it is given.
    ///
    /// An edit without an answer is an `OUTCOME_UNKNOWN` error, and its repeat finds what it wrote.
    pub async fn edit_numbered(
        &self, key: &RegisterKey, seen: u64, number_of: impl Fn(&T) -> u64, same: impl Fn(&T) -> bool,
        next: impl Fn(Option<&T>, NonZeroU64) -> T,
    ) -> Result<NumberedEdit<T>> where T: Clone {
        let ended = self.exchange(key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            match numbered_edit::numbering(held.map(&number_of), held.is_some_and(&same), seen) {
                Ruling::Keep => Ruling::Keep,
                Ruling::Write(number) => match NonZeroU64::new(number) {
                    Some(number) => Ruling::Write(next(held, number)),
                    None => Ruling::Refuse(held.cloned()),
                },
                Ruling::Refuse(()) => Ruling::Refuse(held.cloned()),
            }
        }).await?;
        numbered_result(key, ended)
    }
}

fn told_send_outcome(outcome: Told<Tag, Anomaly>) -> Result<SendOutcome> {
    match outcome {
        Told::Done(tag) => Ok(SendOutcome::Applied(tag)),
        Told::NotDone => Ok(SendOutcome::NotApplied),
        Told::Unknown => Ok(SendOutcome::Unknown),
        Told::Failed(error) => Err(error),
    }
}

fn numbered_result<T>(key: &RegisterKey, ended: Exchanged<T, Option<T>>) -> Result<NumberedEdit<T>> {
    match ended {
        Exchanged::Written(record) | Exchanged::Kept(Some(record)) => Ok(NumberedEdit::Recorded(record.value)),
        Exchanged::Kept(None) => Ok(NumberedEdit::Moved(None)),
        Exchanged::Refused(held) => Ok(NumberedEdit::Moved(held)),
        Exchanged::Contended => Err(Anomaly::from_code(
            crate::errors::CONTENDED, format!("The edit of {key} was contended, and nothing was written"),
        )),
        Exchanged::Unsettled => Err(unsettled(key.as_str())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cloning_a_register_does_not_require_cloning_its_values() {
        #[derive(Serialize, Deserialize)]
        struct Value(u64);

        let register = Register::new(RegisterStore::in_memory(), TEST_FAMILY);
        let key = register.key("scope", &["item"]).unwrap();
        let cloned = register.clone();
        assert!(matches!(cloned.create(&key, &Value(42)).await.unwrap(), CasOutcome::Applied(_)));
        assert_eq!(register.read(&key).await.unwrap().unwrap().value.0, 42);
    }

    #[tokio::test]
    async fn a_decision_is_installed_only_over_the_value_it_was_made_from() {
        let register = Register::<u64>::new(RegisterStore::in_memory(), TEST_FAMILY);
        let key = register.key("scope", &["item"]).unwrap();
        let absent = register.observe(&key).await.unwrap();
        assert_eq!(absent.value(), None);
        assert!(matches!(register.replace_observed(&absent, &1).await.unwrap(), CasOutcome::Applied(_)));
        assert_eq!(register.replace_observed(&absent, &2).await.unwrap(), CasOutcome::Conflict, "a create never replaces");
        let first = register.observe(&key).await.unwrap();
        assert_eq!(first.value(), Some(&1));
        assert!(matches!(register.replace_observed(&first, &2).await.unwrap(), CasOutcome::Applied(_)));
        assert!(matches!(register.cas(Expected::held(&register.read(&key).await.unwrap().unwrap().tag), &1).await.unwrap(), CasOutcome::Applied(_)));
        assert_eq!(register.replace_observed(&first, &3).await.unwrap(), CasOutcome::Conflict, "an equal value written later is another object");
    }

    #[test]
    fn register_inventory_rejects_empty_and_stalled_native_cursors() {
        let cursor = ListContinuation::new("next");
        assert!(check_continuation(None, &ListContinuation::new("")).is_err());
        assert!(check_continuation(Some(&cursor), &cursor).is_err());
        assert!(check_continuation(None, &cursor).is_ok());
    }

    const TEST_FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolMutable,
        WriteDiscipline::CasThenDelete,
        register_owner!(),
        "demo",
        2,
    );

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Counter {
        n: u64,
    }

    #[test]
    fn family_key_builder_emits_canonical_layout_and_enforces_bounds() {
        let key = TEST_FAMILY.key("pool-a", &["item-1"]).unwrap();
        assert_eq!(key.as_str(), "rtdb/pool/pool-a/pool-mutable/rtdb-store/demo/item-1");
        let prefix = TEST_FAMILY.prefix("pool-a", &["sub"]).unwrap();
        assert_eq!(prefix.as_str(), "rtdb/pool/pool-a/pool-mutable/rtdb-store/demo/sub/");
        assert!(TEST_FAMILY.key("pool/a", &["item"]).is_err());
        assert!(TEST_FAMILY.key("pool-a", &[".."]).is_err());
        let oversized = "x".repeat(MAX_REGISTER_KEY_BYTES);
        assert!(TEST_FAMILY.key("pool-a", &[&oversized]).is_err());
    }

    #[test]
    fn envelope_refuses_unknown_format() {
        let bytes = encode_envelope(1, &Counter { n: 7 }).unwrap();
        let err = decode_envelope::<Counter>(2, &bytes).unwrap_err();
        assert_eq!(err.code.name, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn envelope_requires_non_nil_write_identity_and_mints_fresh_bytes_per_write() {
        let first = encode_envelope(2, &Counter { n: 7 }).unwrap();
        let second = encode_envelope(2, &Counter { n: 7 }).unwrap();
        assert_ne!(first, second, "distinct ordinary mutations carry distinct write identities");
        let (v1, id1) = decode_envelope_with_id::<Counter>(2, &first).unwrap();
        let (v2, id2) = decode_envelope_with_id::<Counter>(2, &second).unwrap();
        assert_eq!(v1, Counter { n: 7 });
        assert_eq!(v2, Counter { n: 7 });
        assert_ne!(id1, id2);

        let missing_write = br#"{"format":2,"value":{"n":7}}"#;
        assert_eq!(
            decode_envelope::<Counter>(2, missing_write).unwrap_err().code.name,
            "rtdb.directory/codec",
        );

        let nil_write = br#"{"format":2,"write":"00000000-0000-0000-0000-000000000000","value":{"n":7}}"#;
        assert_eq!(
            decode_envelope::<Counter>(2, nil_write).unwrap_err().code.name,
            "rtdb.directory/codec",
        );
        assert!(WriteId::from_uuid(uuid::Uuid::nil()).is_none());
    }

    #[test]
    fn prepared_write_and_delete_settlement_delegate_to_logkeeper_law_and_preserve_payloads() {
        let store = RegisterStore::in_memory();
        let at = |key: &RegisterKey, tag: &str| Tag::answered(key.as_str(), rtdb_blob::Tag(format!("\"{tag}\"")));
        let create_only_family = RegisterFamily::new(
            GrantClass::PoolCreateOnly,
            WriteDiscipline::CreateOnly,
            crate::register_owner!(),
            "co-law",
            2,
        );
        let co_reg: Register<Counter> = store.family(create_only_family);
        let co_key = co_reg.key("pool-a", &["k"]).unwrap();
        let prepared_co = co_reg.prepare_create(&co_key, &Counter { n: 2 }).unwrap();

        let ours = Identified { value: Counter { n: 2 }, tag: at(&co_key, "ours"), write: prepared_co.write_id() };
        let other = Identified {
            value: Counter { n: 2 },
            tag: at(&co_key, "other"),
            write: WriteId::from_uuid(uuid::Uuid::from_u128(9)).unwrap(),
        };

        let applied = prepared_co.settle_observed(Some(ours.clone()));
        assert_eq!(applied, WriteSettlement::Applied(ours.clone()));
        assert_eq!(applied.tagged(), TaggedSettlement::Landed);
        assert_eq!(applied.law_outcome(), logkeeper_law::Verdict::Decided(logkeeper_law::CasDecision::Won));

        let lost = prepared_co.settle_observed(Some(other.clone()));
        assert_eq!(lost, WriteSettlement::NotApplied(Some(other.clone())));
        assert_eq!(lost.tagged(), TaggedSettlement::Lost);
        assert_eq!(lost.law_outcome(), logkeeper_law::Verdict::Decided(logkeeper_law::CasDecision::Lost));

        let pending = prepared_co.settle_observed(None);
        assert_eq!(pending, WriteSettlement::Pending(None));
        assert_eq!(pending.tagged(), TaggedSettlement::Resend);
        assert_eq!(pending.law_outcome(), logkeeper_law::Verdict::Pending);

        let cas_reg: RemovableRegister<Counter> = store.removable(crate::removable_family!(TEST_FAMILY));
        let cas_key = cas_reg.key("pool-a", &["d"]).unwrap();
        let prev = Identified {
            value: Counter { n: 1 },
            tag: at(&cas_key, "prev"),
            write: WriteId::from_uuid(uuid::Uuid::from_u128(1)).unwrap(),
        };
        let prepared_replace = cas_reg.prepare_replace(&prev, &Counter { n: 2 }).unwrap();
        // Equal payload under a distinct WriteId must settle Unknown/Superseded, never Applied.
        let rival_same_payload = Identified {
            value: Counter { n: 2 },
            tag: at(&cas_key, "rival"),
            write: WriteId::from_uuid(uuid::Uuid::from_u128(3)).unwrap(),
        };
        let superseded = prepared_replace.settle_observed(Some(rival_same_payload.clone()));
        assert_eq!(superseded, WriteSettlement::Unknown(Some(rival_same_payload.clone())));
        assert_eq!(superseded.tagged(), TaggedSettlement::Superseded);
        assert_eq!(superseded.law_outcome(), logkeeper_law::Verdict::Pending);

        // PreparedDelete keys on exact (tag, write), so a recreated object with a fresh WriteId
        // (even under an aliased tag) settles Superseded, never Pending/Resend.
        let delete = cas_reg.prepare_delete(&prev).unwrap();
        assert_eq!(delete.settle_observed(Some(prev.clone())), DeleteSettlement::Pending(prev.clone()));
        assert_eq!(delete.settle_observed::<Counter>(None), DeleteSettlement::Absent);
        let aliased_recreate = Identified { value: Counter { n: 1 }, tag: prev.tag.clone(), write: other.write };
        let del_superseded = delete.settle_observed(Some(aliased_recreate.clone()));
        assert_eq!(del_superseded, DeleteSettlement::Superseded(aliased_recreate));
        assert_eq!(del_superseded.law(), logkeeper_law::DeleteSettlement::Superseded);
    }

    #[test]
    fn a_key_can_be_deleted_only_in_the_family_that_it_was_decided_for() {
        let family = crate::removable_family!(TEST_FAMILY);
        let key = TEST_FAMILY.key("p", &["a", "b"]).unwrap();
        assert_eq!(family.removable_key(key.as_str()).unwrap(), RemovableKey(key.as_str().to_owned()));
        let longer = RegisterFamily::new(
            TEST_FAMILY.grant_class(), TEST_FAMILY.write_discipline(), TEST_FAMILY.owner(), "another", 1,
        ).key("p", &["a"]).unwrap();
        let neighbour = key.as_str().replace(TEST_FAMILY.family(), &format!("{}-kept", TEST_FAMILY.family()));
        let scopeless = key.as_str().replace("/p/", "//");
        for foreign in [longer.as_str(), neighbour.as_str(), scopeless.as_str(), "rtdb/pool/p/a", ""] {
            assert!(family.removable_key(foreign).is_err(), "{foreign}");
            assert!(family.removable_tag(&Tag::answered(foreign, rtdb_blob::Tag("1".into()))).is_err(), "{foreign}");
        }
        const OLD: RemovableRoot = RemovableRoot::new("old/");
        assert!(OLD.removable_key("old/c/1").is_ok());
        for foreign in ["old/", "older/c", key.as_str()] { assert!(OLD.removable_key(foreign).is_err(), "{foreign}"); }
    }

    #[tokio::test]
    async fn register_create_exchange_and_tagged_delete() {
        let store = RegisterStore::in_memory();
        let reg: RemovableRegister<Counter> = store.removable(crate::removable_family!(TEST_FAMILY));
        let key = reg.key("pool-a", &["c1"]).unwrap();

        let created = reg.create(&key, &Counter { n: 1 }).await.unwrap();
        let tag1 = created.applied().expect("first create applies");
        assert_eq!(reg.create(&key, &Counter { n: 2 }).await.unwrap(), CasOutcome::Conflict);

        let updated = reg
            .exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |cur| Ruling::Write(Counter { n: cur.map_or(0, |c| c.n) + 1 }))
            .await
            .and_then(|ended| ended.into_update(&key))
            .unwrap();
        let tag2 = match updated {
            UpdateOutcome::Applied(tagged) => {
                assert_eq!(tagged.value, Counter { n: 2 });
                tagged.tag
            }
            other => panic!("expected applied, got {other:?}"),
        };

        assert_eq!(reg.delete_tagged(&tag1).await.unwrap(), DeleteOutcome::Conflict, "stale tag refuses delete");
        assert_eq!(reg.delete_tagged(&tag2).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(reg.delete_tagged(&tag2).await.unwrap(), DeleteOutcome::Missing);
        assert_eq!(reg.read(&key).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_register_is_created_swapped_and_removed_only_under_its_observed_tag() {
        let store = RegisterStore::in_memory();
        let key = "placed-reclaim/domain/reclaim/x";
        let CasOutcome::Applied(first) = store.create(key, &b"a"[..]).await.unwrap() else {
            panic!("an absent register is created");
        };
        assert_eq!(store.create(key, &b"a"[..]).await.unwrap(), CasOutcome::Conflict, "a create loses even with the same bytes");
        let CasOutcome::Applied(second) = store.cas(Expected::held(&first), &b"b"[..]).await.unwrap() else {
            panic!("a swap under the observed tag lands");
        };
        assert_eq!(store.cas(Expected::held(&first), &b"c"[..]).await.unwrap(), CasOutcome::Conflict);
        assert_eq!(store.read_tagged(&second).await.unwrap(), RegisterRead::Unchanged);
        assert!(matches!(store.read_tagged(&first).await.unwrap(), RegisterRead::Changed(held) if held.value == b"b"[..] && held.tag == second));
        assert_eq!(store.remove_tagged(&first).await.unwrap(), DeleteOutcome::Conflict, "a stale tag removes nothing");
        assert_eq!(store.remove_tagged(&second).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(store.remove_tagged(&second).await.unwrap(), DeleteOutcome::Missing);
        assert_eq!(store.get_tagged(key).await.unwrap(), None);
        assert_eq!(store.read_tagged(&second).await.unwrap(), RegisterRead::Missing);
    }

    #[tokio::test]
    async fn listing_pages_keys_in_order_strictly_after_the_cursor() {
        let store = RegisterStore::in_memory();
        for name in ["c", "a", "d", "b"] {
            store.create(&format!("rtdb/pool/p/{name}"), &b"x"[..]).await.unwrap();
        }
        store.create("rtdb/pool/q/a", &b"x"[..]).await.unwrap();
        let first = store.list("rtdb/pool/p/", None, 2).await.unwrap();
        assert_eq!(first.resume().map(String::as_str), Some("rtdb/pool/p/b"));
        assert_eq!(first.into_items(), ["rtdb/pool/p/a", "rtdb/pool/p/b"]);
        for limit in [2, 10] {
            let last = store.list("rtdb/pool/p/", Some("rtdb/pool/p/b"), limit).await.unwrap();
            assert!(last.is_last(), "a full page can be the last one");
            assert_eq!(last.into_items(), ["rtdb/pool/p/c", "rtdb/pool/p/d"]);
        }
        assert_eq!(store.list_all("rtdb/pool/p/").await.unwrap().len(), 4);
        store.remove("rtdb/pool/p/a").await.unwrap();
        store.remove("rtdb/pool/p/a").await.unwrap();
        assert_eq!(store.list_all("rtdb/pool/p/").await.unwrap(), ["rtdb/pool/p/b", "rtdb/pool/p/c", "rtdb/pool/p/d"]);
    }

    #[tokio::test]
    async fn a_short_provider_page_with_more_behind_it_is_not_the_end() {
        use std::{ops::Range, sync::Arc};
        use async_trait::async_trait;
        use rtdb_blob::{
            AbortOutcome, BlobMeta, BlobStore, ListPage, NamespaceId, StagePayload, UploadToken, error::Result as BlobResult,
        };

        /// Gives one key at a time, whatever it is asked for.
        struct ShortPages(Arc<dyn BlobStore>);

        #[async_trait]
        impl BlobStore for ShortPages {
            fn namespace(&self) -> &NamespaceId { self.0.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.0.create(key, bytes).await }
            async fn replace(&self, key: &ObjectKey, tag: &rtdb_blob::Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.0.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> BlobResult<DeleteOutcome> { self.0.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.0.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.0.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, rtdb_blob::Tag)>> { self.0.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, _: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.0.list_page(prefix, continuation, 1, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.0.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.0.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<AbortOutcome> { self.0.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.0.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        let (opened, _) = MemoryBlobStore::new("short-pages")
            .open_decorated(&StorageRoot::root(), |inner| Arc::new(ShortPages(inner))).unwrap();
        let store = RegisterStore::new(opened.registers);
        for name in ["a", "b", "c", "d"] {
            store.create(&format!("rtdb/pool/p/{name}"), &b"x"[..]).await.unwrap();
        }
        let first = store.list("rtdb/pool/p/", None, 3).await.unwrap();
        assert!(!first.is_last());
        assert_eq!(first.into_items(), ["rtdb/pool/p/a", "rtdb/pool/p/b", "rtdb/pool/p/c"]);
        let whole = store.list("rtdb/pool/p/", None, 4).await.unwrap();
        assert!(whole.is_last());
        assert_eq!(whole.into_items().len(), 4);
    }

    #[tokio::test]
    async fn listing_directories_names_each_once_however_many_keys_it_holds() {
        let store = RegisterStore::in_memory();
        for key in ["b/1", "a/1", "a/2", "a/3", "c/1", "plain"] {
            store.create(&format!("rtdb/pool/p/{key}"), &b"x"[..]).await.unwrap();
        }
        store.create("rtdb/pool/q/z/1", &b"x"[..]).await.unwrap();
        assert_eq!(store.list_directories("rtdb/pool/p/", None, 2).await.unwrap().into_items(), ["a", "b"]);
        assert_eq!(store.list_directories("rtdb/pool/p/", Some("a"), 8).await.unwrap().into_items(), ["b", "c"]);
        assert!(store.list_directories("rtdb/pool/p/", Some("c"), 8).await.unwrap().into_items().is_empty());
    }

    #[tokio::test]
    async fn bounded_update_returns_contended_on_exhausted_budget() {
        let store = RegisterStore::in_memory();
        let reg: Register<Counter> = store.family(TEST_FAMILY);
        let key = reg.key("pool-a", &["hot"]).unwrap();
        reg.create(&key, &Counter { n: 1 }).await.unwrap();

        // Mutate under a stale tag directly so a single-attempt CAS conflicts cleanly.
        let observed = reg.read(&key).await.unwrap().unwrap();
        reg.cas(Expected::held(&observed.tag), &Counter { n: 2 }).await.unwrap();
        assert_eq!(reg.cas(Expected::held(&observed.tag), &Counter { n: 3 }).await.unwrap(), CasOutcome::Conflict);

        let outcome = reg
            .exchange(&key, Attempts::UpTo(2), |cur| {
                let n = cur.map_or(0, |c| c.n);
                if n == 2 {
                    Ruling::Keep
                } else {
                    Ruling::Write(Counter { n: n + 1 })
                }
            })
            .await
            .and_then(|ended| ended.into_update(&key))
            .unwrap();
        assert!(matches!(outcome, UpdateOutcome::Unchanged(Some(Tagged { value: Counter { n: 2 }, .. }))));
    }
}
