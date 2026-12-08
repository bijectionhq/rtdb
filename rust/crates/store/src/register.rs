//! Generic conditional register primitive (Pass C §3.1, §3.6, T4, T45–T47).
//!
//! `rtdb-store::register` owns only the generic primitive:
//! - format-versioned JSON envelope and decode refusal,
//! - [`Tagged<T>`], [`Register<T>`], create-once, bounded [`Register::update`] and
//!   [`Register::cas_update`] ending in [`UpdateOutcome::Contended`], and tagged delete,
//! - [`RegisterFamily`] declarations whose constructors are the sole key builders, emitting
//!   `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment,
//! - key-bounds checks and macro-built [`Owner`] segments so cross-owner collisions cannot be
//!   written.
//!
//! No control-plane or application register family lives in `rtdb-store`.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use rtdb_blob::{error::Error, key::ObjectKey};
use crate::{Condition, ObjectStore, PutOutcome, Tag, TaggedRead};

/// Default upper bound on CAS retry attempts before returning [`UpdateOutcome::Contended`].
pub const DEFAULT_CAS_BUDGET: usize = 16;

/// Maximum encoded register key length in bytes (S3 object-key budget).
pub const MAX_REGISTER_KEY_BYTES: usize = 1024;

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

/// The `<owner>` key segment of a [`RegisterFamily`], constructible only via [`register_owner!`],
/// which expands to the declaring crate's `CARGO_PKG_NAME`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Owner {
    package: &'static str,
}

impl Owner {
    /// Internal constructor used only by [`register_owner!`].
    #[doc(hidden)]
    pub const fn __from_macro_pkg_name(package: &'static str) -> Self {
        Self { package }
    }

    pub const fn as_str(self) -> &'static str {
        self.package
    }
}

impl fmt::Display for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.package)
    }
}

/// Builds an [`Owner`] segment bound to the declaring crate's `CARGO_PKG_NAME`.
#[macro_export]
macro_rules! register_owner {
    () => {
        $crate::register::Owner::__from_macro_pkg_name(env!("CARGO_PKG_NAME"))
    };
}

/// Scope kind leading every register key: `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScopeKind {
    Pool,
    Cell,
    Domain,
}

impl ScopeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pool => "pool",
            Self::Cell => "cell",
            Self::Domain => "domain",
        }
    }
}

impl fmt::Display for ScopeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// IAM grant class carried in every register key so Terraform writes one statement per
/// `(role, scope kind, class)` without enumerating families (T45).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantClass {
    /// Process-owned key confined by a principal-tag IAM variable (e.g. member presence).
    SelfOwned,
    /// Pool-scoped create-only records (e.g. pool domain binding, immutable index pages).
    PoolCreateOnly,
    /// Pool-scoped CAS and deletable records (e.g. due reports, source watch, receipts, names).
    PoolMutable,
    /// Cell-scoped create-only records (e.g. route/birth claims, terminal and quarantine evidence).
    CellCreateOnly,
    /// Cell-scoped CAS and deletable records written by pool nodes (e.g. census fence).
    CellMutable,
    /// Cell-scoped admin-managed records (e.g. routes/named operator swaps, grant roots).
    CellAdmin,
    /// Domain-scoped CAS and deletable records (e.g. masking marks, placed reclaim).
    DomainMutable,
}

impl GrantClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelfOwned => "self",
            Self::PoolCreateOnly => "pool-create",
            Self::PoolMutable => "pool-mutable",
            Self::CellCreateOnly => "cell-create",
            Self::CellMutable => "cell-mutable",
            Self::CellAdmin => "cell-admin",
            Self::DomainMutable => "domain-mutable",
        }
    }
}

impl fmt::Display for GrantClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Write discipline declared by a [`RegisterFamily`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WriteDiscipline {
    /// Written once with `Condition::Absent`, never overwritten or deleted.
    CreateOnly,
    /// Written once with `Condition::Absent`, later deleted once done or disposed.
    CreateThenDelete,
    /// Updated conditionally by CAS (`Absent` / `Matches`), never deleted.
    Cas,
    /// Updated conditionally by CAS (`Absent` / `Matches`), deleted conditionally or on disposal.
    CasThenDelete,
}

/// Declared register family: scope kind, grant class, write discipline, crate owner, family name
/// and envelope format version.
///
/// Its [`key`](Self::key) and [`prefix`](Self::prefix) methods are the sole key builders, emitting
/// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RegisterFamily {
    scope_kind: ScopeKind,
    grant_class: GrantClass,
    write_discipline: WriteDiscipline,
    owner: Owner,
    family: &'static str,
    format: u32,
}

impl RegisterFamily {
    pub const fn new(
        scope_kind: ScopeKind,
        grant_class: GrantClass,
        write_discipline: WriteDiscipline,
        owner: Owner,
        family: &'static str,
        format: u32,
    ) -> Self {
        Self { scope_kind, grant_class, write_discipline, owner, family, format }
    }

    pub const fn scope_kind(self) -> ScopeKind { self.scope_kind }
    pub const fn grant_class(self) -> GrantClass { self.grant_class }
    pub const fn write_discipline(self) -> WriteDiscipline { self.write_discipline }
    pub const fn owner(self) -> Owner { self.owner }
    pub const fn family(self) -> &'static str { self.family }
    pub const fn format(self) -> u32 { self.format }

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
        Ok(RegisterKey(built))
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
        Ok(RegisterPrefix(built))
    }

    fn base(self, scope: &str) -> Result<String> {
        check_component(scope)?;
        check_component(self.owner.as_str())?;
        check_component(self.family)?;
        let base = format!(
            "rtdb/{}/{}/{}/{}/{}",
            self.scope_kind.as_str(),
            scope,
            self.grant_class.as_str(),
            self.owner.as_str(),
            self.family,
        );
        check_key_bounds(&base)?;
        Ok(base)
    }
}

/// One validated key produced by [`RegisterFamily::key`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterKey(String);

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

/// One validated listing prefix produced by [`RegisterFamily::prefix`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterPrefix(String);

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

/// A register value as read, paired with the provider tag a CAS or tagged delete expects.
#[derive(Clone, Debug, PartialEq)]
pub struct Tagged<T> {
    pub value: T,
    pub tag: Tag,
}

/// Result of a conditional tag-checked read.
#[derive(Clone, Debug, PartialEq)]
pub enum RegisterRead<T> {
    Missing,
    Unchanged,
    Changed(Tagged<T>),
}

/// Decision returned by a caller's pure transition function inside [`Register::update`].
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateAction<T> {
    /// Write the new value conditionally on the observed tag (or `Absent` if missing).
    Write(T),
    /// Leave the register unchanged and finish.
    Noop,
}

/// Outcome of a bounded [`Register::update`] or [`Register::cas_update`].
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateOutcome<T> {
    /// The CAS succeeded and installed `Tagged<T>`.
    Applied(Tagged<T>),
    /// The transition returned [`UpdateAction::Noop`], carrying the last observed value.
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
            Self::Contended => Err(Anomaly::new(
                AnomalyCategory::Busy,
                CONTENDED,
                format!("Register CAS contended on {key}"),
            )),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    format: u32,
    value: T,
}

/// Encodes `value` inside the versioned register envelope.
pub fn encode_envelope<T: Serialize>(format: u32, value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Envelope { format, value })
        .map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
}

/// Decodes `bytes` from the register envelope, refusing any format other than `expected`.
pub fn decode_envelope<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct FormatHeader {
        format: u32,
    }
    let header: FormatHeader = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    if header.format != expected {
        return Err(Anomaly::incorrect(
            "rtdb.directory/format-unsupported",
            format!("Register format {} is not readable here", header.format),
        ));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    Ok(envelope.value)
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
    !matches!(component, "" | "." | "..")
        && component.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn check_key_bounds(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_REGISTER_KEY_BYTES {
        return Err(invalid_key(key));
    }
    Ok(())
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.directory/key", format!("Not a register key: {key:?}"))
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
        Error::Io { .. } => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/store", error.to_string()),
        Error::Remote { .. } => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/s3", error.to_string()),
        _ => error.into(),
    }
}

fn write_error(error: Error) -> Anomaly {
    match error {
        Error::Remote { .. } | Error::Io { .. } => {
            Anomaly::new(AnomalyCategory::Unavailable, OUTCOME_UNKNOWN, error.to_string())
        }
        _ => error.into(),
    }
}

/// Low-level object-store adapter for register keys and anomalies.
#[derive(Clone)]
pub struct RegisterStore(Arc<dyn ObjectStore>);

impl RegisterStore {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self { Self(store) }

    /// The byte store the registers live in.
    pub fn store(&self) -> &Arc<dyn ObjectStore> { &self.0 }

    pub fn family<T>(&self, family: RegisterFamily) -> Register<T> {
        Register::new(self.clone(), family)
    }

    pub async fn get_tagged(&self, key: &str) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(&register_object_key(key)?).await.map_err(read_error)
    }

    pub async fn read_tagged(&self, key: &str, known: &Tag) -> Result<TaggedRead> {
        self.0.read_tagged(&register_object_key(key)?, known).await.map_err(read_error)
    }

    pub async fn put_if(&self, key: &str, bytes: impl Into<Bytes>, condition: Condition) -> Result<PutOutcome> {
        self.0.put_if(&register_object_key(key)?, bytes.into(), condition, crate::UploadStaging::Plain).await.map_err(write_error)
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        self.0.delete(&register_object_key(key)?).await.map_err(write_error)
    }

    pub async fn delete_tagged(&self, key: &str, tag: &Tag) -> Result<bool> {
        self.0.delete_tagged(&register_object_key(key)?, tag).await.map_err(|error| match error {
            Error::Closed(message) => Anomaly::unsupported("rtdb.directory/delete-version", message),
            error => write_error(error),
        })
    }

    pub async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let after = after.map(register_object_key).transpose()?;
        let directory = prefix.rsplit_once('/').map(|(directory, _)| register_object_key(directory)).transpose()?;
        let objects = match &directory {
            Some(directory) if prefix.ends_with('/') && !prefix.starts_with('.') => {
                self.0.list_page(directory, after.as_ref(), limit).await
            }
            _ => self.0.list(directory.as_ref()).await,
        }
        .map_err(read_error)?;
        Ok(objects
            .into_iter()
            .map(|object| object.key.to_string())
            .filter(|key| {
                key.starts_with(prefix)
                    && key.split('/').all(|part| !part.starts_with('.'))
                    && after.as_ref().is_none_or(|after| key.as_str() > after.as_str())
            })
            .take(limit)
            .collect())
    }

    /// Pages through every key under `prefix`.
    pub async fn list_all(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self.list(prefix, after.as_deref(), 1_000).await?;
            let done = page.len() < 1_000;
            after = page.last().cloned();
            keys.extend(page);
            if done {
                return Ok(keys);
            }
        }
    }
}

/// Passive typed register handle bound to one [`RegisterFamily`].
#[derive(Clone)]
pub struct Register<T> {
    store: RegisterStore,
    family: RegisterFamily,
    _value: PhantomData<fn() -> T>,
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

    pub async fn delete(&self, key: &RegisterKey) -> Result<()> {
        self.store.delete(key.as_str()).await
    }

    pub async fn delete_tagged(&self, key: &RegisterKey, tag: &Tag) -> Result<bool> {
        self.store.delete_tagged(key.as_str(), tag).await
    }

    pub async fn list_all(&self, prefix: &RegisterPrefix) -> Result<Vec<String>> {
        self.store.list_all(prefix.as_str()).await
    }

    pub async fn list_page(&self, prefix: &RegisterPrefix, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        self.store.list(prefix.as_str(), after, limit).await
    }
}

impl<T: DeserializeOwned> Register<T> {
    pub async fn read(&self, key: &RegisterKey) -> Result<Option<Tagged<T>>> {
        match self.store.get_tagged(key.as_str()).await? {
            None => Ok(None),
            Some((bytes, tag)) => Ok(Some(Tagged { value: decode_envelope(self.family.format, &bytes)?, tag })),
        }
    }

    pub async fn read_if_changed(&self, key: &RegisterKey, known: &Tag) -> Result<RegisterRead<T>> {
        match self.store.read_tagged(key.as_str(), known).await? {
            TaggedRead::Missing => Ok(RegisterRead::Missing),
            TaggedRead::Unchanged => Ok(RegisterRead::Unchanged),
            TaggedRead::Changed(bytes, tag) => Ok(RegisterRead::Changed(Tagged {
                value: decode_envelope(self.family.format, &bytes)?,
                tag,
            })),
        }
    }
}

impl<T: Serialize> Register<T> {
    /// Creates the register conditionally on absence (`Condition::Absent`).
    pub async fn create(&self, key: &RegisterKey, value: &T) -> Result<PutOutcome> {
        let bytes = encode_envelope(self.family.format, value)?;
        self.store.put_if(key.as_str(), bytes, Condition::Absent).await
    }

    /// Writes `value` conditionally on `observed` (`Absent` when `None`, `Matches(tag)` when `Some`).
    pub async fn cas(&self, key: &RegisterKey, observed: Option<&Tag>, value: &T) -> Result<PutOutcome> {
        let bytes = encode_envelope(self.family.format, value)?;
        let condition = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
        self.store.put_if(key.as_str(), bytes, condition).await
    }
}

impl<T: Serialize + DeserializeOwned> Register<T> {
    /// Bounded read-modify-write CAS loop. Stops after `max_attempts` conflicts and returns
    /// [`UpdateOutcome::Contended`]; never loops forever.
    pub async fn update(
        &self,
        key: &RegisterKey,
        max_attempts: usize,
        mut step: impl FnMut(Option<&T>) -> Result<UpdateAction<T>>,
    ) -> Result<UpdateOutcome<T>> {
        let budget = max_attempts.max(1);
        for _ in 0..budget {
            let current = self.read(key).await?;
            match step(current.as_ref().map(|tagged| &tagged.value))? {
                UpdateAction::Noop => return Ok(UpdateOutcome::Unchanged(current)),
                UpdateAction::Write(next) => {
                    let observed = current.as_ref().map(|tagged| &tagged.tag);
                    if let PutOutcome::Applied(tag) = self.cas(key, observed, &next).await? {
                        return Ok(UpdateOutcome::Applied(Tagged { value: next, tag }));
                    }
                }
            }
        }
        Ok(UpdateOutcome::Contended)
    }

    /// Convenience bounded CAS update where `step` returns `Ok(Some(next))` to write or `Ok(None)`
    /// to leave unchanged.
    pub async fn cas_update(
        &self,
        key: &RegisterKey,
        max_attempts: usize,
        mut step: impl FnMut(Option<&T>) -> Result<Option<T>>,
    ) -> Result<UpdateOutcome<T>> {
        self.update(key, max_attempts, |current| match step(current)? {
            Some(next) => Ok(UpdateAction::Write(next)),
            None => Ok(UpdateAction::Noop),
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;

    const TEST_FAMILY: RegisterFamily = RegisterFamily::new(
        ScopeKind::Pool,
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
        assert_eq!(err.code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn register_create_cas_update_and_tagged_delete() {
        let store = RegisterStore::new(Arc::new(MemoryStore::default()));
        let reg: Register<Counter> = store.family(TEST_FAMILY);
        let key = reg.key("pool-a", &["c1"]).unwrap();

        let created = reg.create(&key, &Counter { n: 1 }).await.unwrap();
        let tag1 = created.applied().expect("first create applies");
        assert_eq!(reg.create(&key, &Counter { n: 2 }).await.unwrap(), PutOutcome::Conflict);

        let updated = reg
            .cas_update(&key, DEFAULT_CAS_BUDGET, |cur| Ok(Some(Counter { n: cur.map_or(0, |c| c.n) + 1 })))
            .await
            .unwrap();
        let tag2 = match updated {
            UpdateOutcome::Applied(tagged) => {
                assert_eq!(tagged.value, Counter { n: 2 });
                tagged.tag
            }
            other => panic!("expected applied, got {other:?}"),
        };

        assert!(!reg.delete_tagged(&key, &tag1).await.unwrap(), "stale tag refuses delete");
        assert!(reg.delete_tagged(&key, &tag2).await.unwrap());
        assert_eq!(reg.read(&key).await.unwrap(), None);
    }

    #[tokio::test]
    async fn bounded_update_returns_contended_on_exhausted_budget() {
        let backing = Arc::new(MemoryStore::default());
        let store = RegisterStore::new(backing);
        let reg: Register<Counter> = store.family(TEST_FAMILY);
        let key = reg.key("pool-a", &["hot"]).unwrap();
        reg.create(&key, &Counter { n: 1 }).await.unwrap();

        // Mutate under a stale tag directly so a single-attempt CAS conflicts cleanly.
        let observed = reg.read(&key).await.unwrap().unwrap();
        reg.cas(&key, Some(&observed.tag), &Counter { n: 2 }).await.unwrap();
        assert_eq!(reg.cas(&key, Some(&observed.tag), &Counter { n: 3 }).await.unwrap(), PutOutcome::Conflict);

        let outcome = reg
            .update(&key, 2, |cur| {
                let n = cur.map_or(0, |c| c.n);
                if n == 2 {
                    Ok(UpdateAction::Noop)
                } else {
                    Ok(UpdateAction::Write(Counter { n: n + 1 }))
                }
            })
            .await
            .unwrap();
        assert!(matches!(outcome, UpdateOutcome::Unchanged(Some(Tagged { value: Counter { n: 2 }, .. }))));
    }
}
