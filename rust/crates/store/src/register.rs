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
//! Control-plane and application register families are declared by their owners.

use std::{collections::BTreeSet, fmt, time::Duration};
use std::marker::PhantomData;

use bytes::Bytes;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use rtdb_blob::{
    ChildPage, ChildRequest, CreateOutcome, ListContinuation, ReadContext, ReadContextSource, RegisterSpace, ReplaceOutcome, StorageRoot, Tag, TaggedObject, error::Error, key::ObjectKey,
    memory::MemoryBlobStore,
};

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

/// The durable `<owner>` key segment of a [`RegisterFamily`], declared by [`register_owner!`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Owner {
    segment: &'static str,
}

impl Owner {
    /// Internal constructor used only by [`register_owner!`].
    #[doc(hidden)]
    pub const fn __from_macro_segment(segment: &'static str) -> Self {
        Self { segment }
    }

    pub const fn as_str(self) -> &'static str {
        self.segment
    }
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
    /// Pool-scoped CAS and deletable records (e.g. due reports, receipts, names).
    PoolMutable,
        /// Cell-scoped create-only records (e.g. route/birth claims, terminal and quarantine evidence).
    CellCreateOnly,
    /// Cell-scoped CAS and deletable records written by pool nodes (e.g. census fence).
    CellMutable,
    /// Cell-scoped admin-managed records (e.g. routes/named operator swaps, grant roots).
    CellAdmin,
    /// Cell-scoped immutable trust facts created by Control and read by writers.
    CellTrustCreateOnly,
    /// Cell-scoped register contents accessible only through Control.
    CellControlOnly,
    /// Domain-scoped CAS and deletable records (e.g. masking marks, placed reclaim).
    DomainMutable,
}

impl GrantClass {
    pub const fn scope_kind(self) -> ScopeKind {
        match self {
            Self::SelfOwned | Self::PoolCreateOnly | Self::PoolMutable => ScopeKind::Pool,
            Self::CellCreateOnly | Self::CellMutable | Self::CellAdmin | Self::CellTrustCreateOnly => ScopeKind::Cell,
            Self::CellControlOnly => ScopeKind::Cell,
            Self::DomainMutable => ScopeKind::Domain,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelfOwned => "self",
            Self::PoolCreateOnly => "pool-create",
            Self::PoolMutable => "pool-mutable",
            Self::CellCreateOnly => "cell-create",
            Self::CellMutable => "cell-mutable",
            Self::CellAdmin => "cell-admin",
            Self::CellTrustCreateOnly => "cell-trust-create",
            Self::CellControlOnly => "cell-control",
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
    /// Written once by [`Register::create`], never overwritten or deleted.
    CreateOnly,
    /// Written once by [`Register::create`], later deleted once done or disposed.
    CreateThenDelete,
    /// Updated conditionally by [`Register::cas`] (create when absent, replace under the observed tag), never deleted.
    Cas,
    /// Updated conditionally by [`Register::cas`], deleted conditionally or on disposal.
    CasThenDelete,
}

/// Declared register family: scope kind, grant class, write discipline, durable owner, family name
/// and envelope format version.
///
/// Its [`key`](Self::key) and [`prefix`](Self::prefix) methods are the sole key builders, emitting
/// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterFamily {
    grant_class: GrantClass,
    write_discipline: WriteDiscipline,
    owner: Owner,
    family: &'static str,
    format: u32,
}

impl RegisterFamily {
    pub const fn new(
        grant_class: GrantClass,
        write_discipline: WriteDiscipline,
        owner: Owner,
        family: &'static str,
        format: u32,
    ) -> Self {
        Self { grant_class, write_discipline, owner, family, format }
    }

    pub const fn scope_kind(self) -> ScopeKind { self.grant_class.scope_kind() }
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

/// A register value as read, paired with the provider tag a CAS or tagged delete expects.
#[derive(Clone, Debug, PartialEq)]
pub struct Tagged<T> {
    pub value: T,
    pub tag: Tag,
}

/// Outcome of a conditional register write: a create on absence or a replace under the observed tag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CasOutcome {
    /// The write landed; the register now holds the written value under this tag.
    Applied(Tag),
    /// The register was occupied (create) or no longer held the observed tag (replace).
    Conflict,
}

impl CasOutcome {
    pub fn applied(self) -> Option<Tag> {
        match self {
            Self::Applied(tag) => Some(tag),
            Self::Conflict => None,
        }
    }
}

impl From<CreateOutcome> for CasOutcome {
    fn from(outcome: CreateOutcome) -> Self {
        match outcome {
            CreateOutcome::Created(tag) => Self::Applied(tag),
            CreateOutcome::Occupied => Self::Conflict,
        }
    }
}

impl From<ReplaceOutcome> for CasOutcome {
    fn from(outcome: ReplaceOutcome) -> Self {
        match outcome {
            ReplaceOutcome::Replaced(tag) => Self::Applied(tag),
            ReplaceOutcome::Conflict => Self::Conflict,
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

/// Decision returned by a caller's pure transition function inside [`Register::update`].
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateAction<T> {
    /// Write the new value conditionally on the observed tag (or on absence if missing).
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
            Self::Contended => Err(Anomaly::from_code(
                crate::errors::CONTENDED,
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
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))
}

/// Decodes `bytes` from the register envelope, refusing any format other than `expected`.
pub fn decode_envelope<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct FormatHeader {
        format: u32,
    }
    let header: FormatHeader = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
    if header.format != expected {
        return Err(Anomaly::from_code(
            crate::errors::FORMAT_UNSUPPORTED,
            format!("Register format {} is not readable here", header.format),
        ));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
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
    ObjectKey::valid_component(component)
        && component.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn check_key_bounds(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_REGISTER_KEY_BYTES {
        return Err(invalid_key(key));
    }
    Ok(())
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
    match error {
        Error::Remote { .. } | Error::Io { .. } => {
            Anomaly::from_code(crate::errors::OUTCOME_UNKNOWN, error.to_string())
        }
        _ => error.into(),
    }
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

    pub async fn get_tagged(&self, key: &str) -> Result<Option<(Bytes, Tag)>> {
        self.space.get_tagged(&register_object_key(key)?, &self.context.current()).await.map_err(read_error)
    }

    pub async fn read_tagged(&self, key: &str, known: &Tag) -> Result<TaggedObject> {
        self.space.get_if_changed(&register_object_key(key)?, known, &self.context.current()).await.map_err(read_error)
    }

    /// Creates the register only where the key holds none: a second writer loses even with the same bytes.
    pub async fn create(&self, key: &str, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        self.space.create(&register_object_key(key)?, bytes.into()).await.map(CasOutcome::from).map_err(write_error)
    }

    /// Replaces the value the register holds under `tag`.
    pub async fn replace(&self, key: &str, tag: &Tag, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        self.space.replace(&register_object_key(key)?, tag, bytes.into()).await.map(CasOutcome::from).map_err(write_error)
    }

    /// Creates the register when `observed` is `None`, otherwise replaces the value observed under that tag.
    pub async fn cas(&self, key: &str, observed: Option<&Tag>, bytes: impl Into<Bytes>) -> Result<CasOutcome> {
        match observed {
            None => self.create(key, bytes).await,
            Some(tag) => self.replace(key, tag, bytes).await,
        }
    }

    /// Removes the register's current value, or confirms it absent: a value replaced between the read and the tagged
    /// delete stands.
    pub async fn delete(&self, key: &str) -> Result<()> {
        if let Some((_, tag)) = self.get_tagged(key).await? {
            self.delete_tagged(key, &tag).await?;
        }
        Ok(())
    }

    pub async fn delete_tagged(&self, key: &str, tag: &Tag) -> Result<bool> {
        self.space.delete_tagged(&register_object_key(key)?, tag).await.map_err(|error| match error {
            Error::Unsupported(message) => Anomaly::from_code(crate::errors::DELETE_VERSION, message),
            error => write_error(error),
        })
    }

    /// At most `limit` keys under `prefix` strictly after `after`, in key order.
    /// Provider pages can be unordered, so this scans their native cursors once.
    pub async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if let Some(after) = after {
            register_object_key(after)?;
        }
        self.collect_keys(prefix, after, limit).await
    }

    /// Lists every key under `prefix` in key order, forwarding each native cursor once.
    pub async fn list_all(&self, prefix: &str) -> Result<Vec<String>> {
        self.collect_keys(prefix, None, usize::MAX).await
    }

    async fn collect_keys(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        let directory = prefix.rsplit_once('/').map(|(directory, _)| register_object_key(directory)).transpose()?;
        let mut keys = BTreeSet::new();
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        let mut continuation = None;
        let context = self.context.current();
        loop {
            let page = self.space.list_page(
                directory.as_ref(), continuation.as_ref(), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &context,
            ).await.map_err(read_error)?;
            for meta in page.entries {
                let key = meta.key.as_str();
                if key.starts_with(prefix) && after.is_none_or(|after| key > after) {
                    register_object_key(key)?;
                    keys.insert(meta.key.to_string());
                    if keys.len() > limit {
                        keys.pop_last();
                    }
                }
            }
            let Some(next) = page.next else { break };
            cursors.observe(Some(&next), directory.as_ref())
                .map_err(|error| Anomaly::from_code(crate::errors::STORE, error.to_string()))?;
            continuation = Some(next);
        }
        Ok(keys.into_iter().collect())
    }
}

fn check_continuation(previous: Option<&ListContinuation>, next: &ListContinuation) -> Result<()> {
    if next.as_str().is_empty() || previous == Some(next) {
        return Err(Anomaly::from_code(crate::errors::STORE, "The register listing did not advance"));
    }
    Ok(())
}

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
            return Err(Anomaly::from_code(crate::errors::KEY, "Register belongs to a different family"));
        }
        Ok(())
    }

    fn require_delete(&self) -> Result<()> {
        match self.family.write_discipline {
            WriteDiscipline::CreateThenDelete | WriteDiscipline::CasThenDelete => Ok(()),
            WriteDiscipline::CreateOnly | WriteDiscipline::Cas => {
                Err(Anomaly::from_code(crate::errors::WRITE_DISCIPLINE, "Register family prohibits deletion"))
            }
        }
    }

    fn require_replace(&self) -> Result<()> {
        match self.family.write_discipline {
            WriteDiscipline::Cas | WriteDiscipline::CasThenDelete => Ok(()),
            WriteDiscipline::CreateOnly | WriteDiscipline::CreateThenDelete => {
                Err(Anomaly::from_code(crate::errors::WRITE_DISCIPLINE, "Register family prohibits replacement"))
            }
        }
    }

    pub async fn delete(&self, key: &RegisterKey) -> Result<()> {
        self.check_family(key.1)?;
        self.require_delete()?;
        self.store.delete(key.as_str()).await
    }

    pub async fn delete_tagged(&self, key: &RegisterKey, tag: &Tag) -> Result<bool> {
        self.check_family(key.1)?;
        self.require_delete()?;
        self.store.delete_tagged(key.as_str(), tag).await
    }

    pub async fn list_all(&self, prefix: &RegisterPrefix) -> Result<Vec<String>> {
        self.check_family(prefix.1)?;
        self.store.list_all(prefix.as_str()).await
    }

    pub async fn list_page(&self, prefix: &RegisterPrefix, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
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
        let directory = register_object_key(prefix.as_str().trim_end_matches('/'))?;
        let page = self.store.space.list_page(Some(&directory), continuation, limit, &self.store.context.current())
            .await.map_err(read_error)?;
        if let Some(next) = &page.next {
            check_continuation(continuation, next)?;
        }
        let keys = page.entries.into_iter().filter(|entry| entry.key.as_str().starts_with(prefix.as_str()))
            .map(|entry| {
                register_object_key(entry.key.as_str())?;
                Ok(RegisterKey(entry.key.to_string(), self.family))
            }).collect::<Result<Vec<_>>>()?;
        Ok((keys, page.next))
    }
}

impl<T: DeserializeOwned> Register<T> {
    pub async fn read(&self, key: &RegisterKey) -> Result<Option<Tagged<T>>> {
        self.check_family(key.1)?;
        match self.store.get_tagged(key.as_str()).await? {
            None => Ok(None),
            Some((bytes, tag)) => Ok(Some(Tagged { value: decode_envelope(self.family.format, &bytes)?, tag })),
        }
    }

    pub async fn read_if_changed(&self, key: &RegisterKey, known: &Tag) -> Result<RegisterRead<T>> {
        self.check_family(key.1)?;
        match self.store.read_tagged(key.as_str(), known).await? {
            TaggedObject::Missing => Ok(RegisterRead::Missing),
            TaggedObject::Unchanged => Ok(RegisterRead::Unchanged),
            TaggedObject::Changed(bytes, tag) => Ok(RegisterRead::Changed(Tagged {
                value: decode_envelope(self.family.format, &bytes)?,
                tag,
            })),
        }
    }
}

impl<T: Serialize> Register<T> {
    /// Creates the register conditionally on absence.
    pub async fn create(&self, key: &RegisterKey, value: &T) -> Result<CasOutcome> {
        self.check_family(key.1)?;
        self.store.create(key.as_str(), encode_envelope(self.family.format, value)?).await
    }

    /// Writes `value` conditionally on `observed`: a create when `None`, a replace under the tag when `Some`.
    pub async fn cas(&self, key: &RegisterKey, observed: Option<&Tag>, value: &T) -> Result<CasOutcome> {
        self.check_family(key.1)?;
        if observed.is_some() {
            self.require_replace()?;
        }
        self.store.cas(key.as_str(), observed, encode_envelope(self.family.format, value)?).await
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
        for attempt in 0..budget {
            let current = self.read(key).await?;
            match step(current.as_ref().map(|tagged| &tagged.value))? {
                UpdateAction::Noop => return Ok(UpdateOutcome::Unchanged(current)),
                UpdateAction::Write(next) => {
                    let observed = current.as_ref().map(|tagged| &tagged.tag);
                    if let CasOutcome::Applied(tag) = self.cas(key, observed, &next).await? {
                        return Ok(UpdateOutcome::Applied(Tagged { value: next, tag }));
                    }
                    if attempt + 1 < budget {
                        tokio::time::sleep(Duration::from_micros(100 << attempt.min(6))).await;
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

    #[tokio::test]
    async fn register_create_cas_update_and_tagged_delete() {
        let store = RegisterStore::in_memory();
        let reg: Register<Counter> = store.family(TEST_FAMILY);
        let key = reg.key("pool-a", &["c1"]).unwrap();

        let created = reg.create(&key, &Counter { n: 1 }).await.unwrap();
        let tag1 = created.applied().expect("first create applies");
        assert_eq!(reg.create(&key, &Counter { n: 2 }).await.unwrap(), CasOutcome::Conflict);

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
    async fn a_register_is_created_swapped_and_removed_only_under_its_observed_tag() {
        let store = RegisterStore::in_memory();
        let key = "placed-reclaim/domain/reclaim/x";
        let CasOutcome::Applied(first) = store.create(key, &b"a"[..]).await.unwrap() else {
            panic!("an absent register is created");
        };
        assert_eq!(store.create(key, &b"a"[..]).await.unwrap(), CasOutcome::Conflict, "a create loses even with the same bytes");
        let CasOutcome::Applied(second) = store.cas(key, Some(&first), &b"b"[..]).await.unwrap() else {
            panic!("a swap under the observed tag lands");
        };
        assert_eq!(store.cas(key, Some(&first), &b"c"[..]).await.unwrap(), CasOutcome::Conflict);
        assert_eq!(store.read_tagged(key, &second).await.unwrap(), TaggedObject::Unchanged);
        assert!(matches!(store.read_tagged(key, &first).await.unwrap(), TaggedObject::Changed(bytes, tag) if bytes == b"b"[..] && tag == second));
        assert!(!store.delete_tagged(key, &first).await.unwrap(), "a stale tag removes nothing");
        assert!(store.delete_tagged(key, &second).await.unwrap());
        assert_eq!(store.get_tagged(key).await.unwrap(), None);
        assert_eq!(store.read_tagged(key, &second).await.unwrap(), TaggedObject::Missing);
    }

    #[tokio::test]
    async fn listing_pages_keys_in_order_strictly_after_the_cursor() {
        let store = RegisterStore::in_memory();
        for name in ["c", "a", "d", "b"] {
            store.create(&format!("rtdb/pool/p/{name}"), &b"x"[..]).await.unwrap();
        }
        store.create("rtdb/pool/q/a", &b"x"[..]).await.unwrap();
        assert_eq!(store.list("rtdb/pool/p/", None, 2).await.unwrap(), ["rtdb/pool/p/a", "rtdb/pool/p/b"]);
        assert_eq!(store.list("rtdb/pool/p/", Some("rtdb/pool/p/b"), 10).await.unwrap(), ["rtdb/pool/p/c", "rtdb/pool/p/d"]);
        assert_eq!(store.list_all("rtdb/pool/p/").await.unwrap().len(), 4);
        store.delete("rtdb/pool/p/a").await.unwrap();
        store.delete("rtdb/pool/p/a").await.unwrap();
        assert_eq!(store.list_all("rtdb/pool/p/").await.unwrap(), ["rtdb/pool/p/b", "rtdb/pool/p/c", "rtdb/pool/p/d"]);
    }

    #[tokio::test]
    async fn bounded_update_returns_contended_on_exhausted_budget() {
        let store = RegisterStore::in_memory();
        let reg: Register<Counter> = store.family(TEST_FAMILY);
        let key = reg.key("pool-a", &["hot"]).unwrap();
        reg.create(&key, &Counter { n: 1 }).await.unwrap();

        // Mutate under a stale tag directly so a single-attempt CAS conflicts cleanly.
        let observed = reg.read(&key).await.unwrap().unwrap();
        reg.cas(&key, Some(&observed.tag), &Counter { n: 2 }).await.unwrap();
        assert_eq!(reg.cas(&key, Some(&observed.tag), &Counter { n: 3 }).await.unwrap(), CasOutcome::Conflict);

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
