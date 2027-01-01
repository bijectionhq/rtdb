//! The typed adapter submission (`dev/doc/typed-tables.adoc`): predicate guards and typed mutations over typed
//! tables, decided at one ordered predecessor by the typed engine.

#[cfg(feature = "arrow")]
pub mod columnar;
pub mod decision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_support;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod edit_time;
mod envelope;
#[allow(clippy::indexing_slicing, reason = "The incarnation has exactly 24 bytes.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod incarnation;
pub use incarnation::DatabaseIncarnation;
mod ordinal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scope_ceiling;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page;
mod recorded;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sorts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod window_step;

use row_support::{RestsOn, tells_of_rows};
use sorts::{Ask, Sort};
pub use envelope::{PreparedSubmission, SubmissionPlan, SubmitRecords};
pub use ordinal::SubmissionOrdinals;
#[cfg(feature = "arrow")]
pub use columnar::ColumnarSubmitBatch;
pub use instant::Instant;
pub use recorded::{ArmEffects, Blinding, Commitments, Part, PartBlinding};
pub use window::HistoryWindow;
pub use window_step::WindowSide;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, WitnessEvidence};
use rtdb_storage_encoding::{coord::{LogCut, LogId, SpeculativeGeneration, TimedCut, Version}, hash::Digest};
use {rtdb_value::{error::Result as AnomalyResult, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use rtdb_domain::{retry_identity::RetryIdentity, scope::ScopeFilter};

use rtdb_index::lifecycle::SectionCoverage;
use rtdb_read::{filter::{MembershipOperand, Predicate, WitnessSelection}, summary_witness::SummaryWitness};
use rtdb_schema::model::{Defined, Row, TableDef, TableName, Value as TypedValue};
use rtdb_storage_encoding::row_key::row_key;
use rtdb_domain::row_ends::{Ending, VersionName, ends_taken};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes {
        writes: Vec<Write>,
        adds: Vec<AddResult>,
        erasures: Vec<[u8; 16]>,
        /// How many versions its erases leave to later records for the erasure fold. The transaction record says so in an
        /// effect, and the frame does not repeat it.
        rows_owed: usize,
    },
    Refused(Refusal),
}

/// The published speculative generation and position of a new typed decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Decided {
    pub generation: SpeculativeGeneration,
    pub position: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubmitWorkReport {
    pub receipt_checks: u64,
    pub witness_checks: u64,
    pub guard_checks: u64,
    pub mutation_checks: u64,
}

/// A departing writer's handoff: the epoch it departs from, the cut its last batch committed at, and what the successor's
/// seal needs.
///
/// The seal is the cell lifecycle's planned move on the successor node: its seal of the head register at `version`
/// to `Hot{successor}`, which installs head version `version + 1` as the successor's epoch, then
/// opening the writer on the `Won` that seal returns. A seal expecting any other version fails, so no other
/// seal lands between this handoff and that one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterHandoff {
    pub epoch: u64,
    pub cut: rtdb_storage_encoding::coord::TimedCut,
    /// The head register's version this writer's seat stands at: the version the successor's seal expects.
    pub version: u64,
    /// The departing writer's key, the `writer` of the `Hot` head the successor's seal replaces.
    pub last_writer: [u8; 32],
    /// The schemas that the database has admitted, which the successor must read.
    pub schemas: rtdb_history::admission::AdmittedSchemas,
}

/// The grant a granted adapter submission carries to its writer decision: the instant the grant expires, and whether it
/// carries erase rights. A suspended database admits a granted submit only when its operations erase and nothing else
/// and its grant carries erase rights (`rtdb_writer` `granted_kind`); the scope is checked either way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitGrant {
    pub expiry: Timestamp,
    pub erases: bool,
}

/// The applied cut and adapter outcome from a submission.
pub struct AdapterReceipt {
    pub basis: rtdb_storage_encoding::coord::Cut,
    pub system_time: Timestamp,
    pub adapter: Option<Evidence>,
    /// The common guard judged in an unrecorded caller conflict.
    pub reservation_guard: Option<Guard>,
    /// Opens the commitment the decision's frame header signed ([`decision::commitment`]).
    pub decision: Option<decision::Binding>,
    /// Whether an earlier send committed this decision, rather than the turn this receipt answers.
    pub replayed: bool,
}

/// The writer an adapter exchange binds to at admission: the log it appends to and its writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWriter {
    pub db_log: LogId,
    pub epoch: u64,
}

/// A row by its table and `_id`.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub table: TableRef,
    pub bytes: Bytes,
}

impl Key {
    pub fn typed_table(&self) -> Option<TableName> { TableName::new(&self.table.schema, &self.table.table) }
}

/// A guard, judged at the batch's predecessor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Guard {
    /// No commit in `(since, predecessor]` wrote a version of a row whose before-image or after-image satisfies
    /// `predicate`; an erase, a restore or a schema change of the table after `since` counts as such a write.
    Unchanged { predicate: Predicate, since: u64 },
    /// No row version visible at the predecessor satisfies `predicate`.
    Absent { predicate: Predicate },
    /// An authenticated dependency of an earlier index-served read: an encoded
    /// [`GuardToken`](rtdb_index::guard_token::GuardToken), exactly as the read answered it.
    Witnessed { sealed: Vec<u8> },
    /// Re-evaluate the query only when its authenticated dependency may have changed.
    Query(rtdb_read::query_witness::QueryWitness),
    Global { record: GlobalRef, generation: Version },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum GlobalRef {
    Definition(TableName),
    Named(Vec<u8>),
}

/// Generation observations together with the cut and incarnation they describe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GlobalGenerationsAt {
    pub cut: TimedCut,
    pub incarnation: DatabaseIncarnation,
    pub entries: Vec<(GlobalRef, Option<Version>)>,
}

impl Guard {
    pub fn predicate(&self) -> Option<&Predicate> {
        match self {
            Self::Unchanged { predicate, .. } | Self::Absent { predicate } => Some(predicate),
            Self::Witnessed { .. } | Self::Query(_) | Self::Global { .. } => None,
        }
    }

    pub fn resolve_literal_union(&mut self) {
        match self {
            Self::Unchanged { predicate, .. } | Self::Absent { predicate } => {
                if let Some(resolved) = predicate.literal_union() { *predicate = resolved; }
            }
            Self::Witnessed { .. } | Self::Query(_) | Self::Global { .. } => {}
        }
    }

    pub fn indexed_basis(&self) -> Option<(&Predicate, Option<Version>)> {
        match self {
            Self::Absent { predicate } if predicate.has_membership() => Some((predicate, None)),
            Self::Unchanged { predicate, since } if predicate.has_membership() => Some((predicate, Some(Version(*since)))),
            _ => None,
        }
    }
}

/// A guard's destinations at its admitted basis and the registry dependency that selected them.
pub struct IndexedGuardBasis {
    pub data: Option<Predicate>,
    pub registry: WitnessEvidence<WitnessSelection, SummaryWitness>,
}

impl IndexedGuardBasis {
    /// The caller supplies admitted registry entries from the same cut, including the table's own visibility and mask.
    pub fn capture(
        predicate: &Predicate, cut: TimedCut, incarnation: u64, scope: &ScopeFilter,
        mut members: impl FnMut(&[u8], MembershipOperand<'_>) -> AnomalyResult<(BTreeSet<Vec<u8>>, MembershipRange)>,
    ) -> AnomalyResult<Self> {
        let mut places: BTreeSet<_> = predicate.exact_destinations().cloned().collect();
        let mut footprint = DerivedFootprint::place_selection();
        for (family, operand) in predicate.memberships() {
            let (selected, dependency) = members(family, operand)?;
            places.extend(selected);
            footprint = footprint.with_membership(dependency);
        }
        let registry = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(predicate), footprint, cut.system_time);
        Ok(Self { data: predicate.at(places), registry })
    }

    /// Folds another owner's part of the same guard at the same basis (SHARD-v2 R43, R57 §3): the destinations are the
    /// deduplicated union of every registry owner's members, and the registry evidence stays this (the deciding owner's) one.
    pub fn absorb(&mut self, part: Self) {
        match (&mut self.data, part.data) {
            (Some(data), Some(more)) => data.partition_in.extend(more.partition_in),
            (slot, more) => if slot.is_none() { *slot = more; },
        }
    }
}

#[derive(Clone, Debug)]
pub struct IndexedGuardSelection {
    pub data: Option<Predicate>,
    pub registry_changed: Option<Version>,
}

#[derive(Clone, Copy, Debug)]
pub enum IndexedGuardError {
    InvalidPredicate,
    History(ChangeError),
}

/// Why the witness or the held answer of a guard has no judgment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WitnessError {
    Invalid,
    /// The answer is older than each that can still be held.
    TooOld { answer_floor: Version },
    EvidenceUnavailable,
}

/// A declared column's value in a put: a literal, or a commit term the judge fills at ordering.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Term {
    Value(TypedValue),
    /// The batch's assigned history time plus `plus_micros`, saturating, as a timestamp.
    CommitTime { plus_micros: i64 },
    /// The batch's position, as an `Int64`.
    CommitPosition,
}

/// One row version to write.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PutRow {
    pub key: rtdb_schema::model::PrimaryKey,
    pub units: BTreeSet<Vec<u8>>,
    pub valid_from: Option<Instant>,
    pub valid_to: Option<Instant>,
    pub expires: Option<Instant>,
    pub columns: BTreeMap<String, Term>,
}

impl PutRow {
    /// Derive the address from the declared primary key before routing the write.
    pub fn from_columns(def: &TableDef, columns: BTreeMap<String, TypedValue>) -> Result<Self, String> {
        let key = def.primary_address(&columns)?;
        Ok(Self {
            key, units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
            columns: columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
        })
    }
}

/// Erase every row version that carries any of `scope_keys`, in every typed table, in all history and in every fork.
/// Submitted only at the root of a fork family: a database with an ancestor refuses it `InvalidMutation`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EraseScope {
    pub scope_keys: BTreeSet<Vec<u8>>,
}

/// Checked addition to a non-key Int64 column. Missing endpoints span the i64 domain.
/// A missing or expired row starts at zero and is created with just the key and result, without units or expiry.
/// On a live row the field must hold an Int64 and all other fields and attachments are preserved.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AtomicAdd {
    pub table: TableName,
    pub key: rtdb_schema::model::PrimaryKey,
    pub column: String,
    pub delta: i64,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

/// One mutation of an application's guarded batch ([`Submit`]), as `rtdb.v1.tables` names it (`Mutation.op`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Mutation {
    InstantSeries(rtdb_series::instant::Edit),
    /// Create a table or evolve its definition while keeping its rows. Maintenance builds its missing projections.
    Define(TableDef),
    DefineGoverned { def: TableDef, visibility: rtdb_domain::scope::ScopeTagColumn },
    ActivateIndexStage(rtdb_domain::typed_tables::IndexActivation),
    DropTable { table: TableName, permit: [u8; 32] },
    Put { table: TableName, row: PutRow },
    /// Ends the live row. `units` are what the removal depends on, judged whether or not the row is there.
    Delete { table: TableName, key: rtdb_schema::model::PrimaryKey, units: BTreeSet<Vec<u8>> },
    Erase(EraseScope),
    /// A page of the writer's expiry sweep (transaction.allium `SweepExpiredRows`).
    SweepExpired(Vec<ExpiryEntry>),
    /// A page of the writer's reclamation of ended bound generations (transaction.allium `ReclaimEndedBound`).
    ReclaimBounds(Vec<LedgerRow>),
    /// A page of the writer's seeding of a bound begun on a table with rows (transaction.allium `SeedBound`).
    SeedBound(BoundSeedPage),
    /// Retract the visible slices of a row in a valid-time interval resolved at ordering.
    /// Each ended slice depends on every one of `units`, judged as a delete's are.
    Retract { table: TableName, key: rtdb_schema::model::PrimaryKey, from: Option<Instant>, to: Option<Instant>, units: BTreeSet<Vec<u8>> },
    /// Require at most one live row for the indexed tuple after the batch's writes.
    RequireUnique(UniqueCondition),
    /// Authorizes expiry summaries over the named uncovered fields at table creation.
    DefineWithCoverage { def: TableDef, visibility: Option<rtdb_domain::scope::ScopeTagColumn>, uncovered_fields: BTreeSet<String> },
    SetGlobal { key: Vec<u8>, value_digest: Digest },
    AddOwnerCounter(rtdb_bounds::owner_counter::Add),
    SettleOwnerCounter(rtdb_bounds::owner_counter::Settlement),
    AtomicAdd(AtomicAdd),
}

/// Whether the answer to `arm` tells the caller about stored rows that the request does not give. Such an arm needs Read.
pub fn reads_rows(arm: &[Mutation]) -> bool {
    let parts: Vec<_> = arm.iter().map(|op| op.rests_on()).collect();
    tells_of_rows(&parts)
}

impl Mutation {
    fn rests_on(&self) -> RestsOn {
        match self {
            Self::AtomicAdd(_) | Self::RequireUnique(_) => RestsOn::Stored,
            Self::InstantSeries(_) | Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::ActivateIndexStage(_) | Self::DropTable { .. } | Self::Put { .. }
            | Self::Delete { .. } | Self::Retract { .. } | Self::Erase(_)
            | Self::SweepExpired(_) | Self::ReclaimBounds(_)
            | Self::SeedBound(_)
            | Self::SetGlobal { .. } | Self::AddOwnerCounter(_) | Self::SettleOwnerCounter(_) => RestsOn::Request,
        }
    }

    /// Whether its decision needs a keeper time that only a round gives. An append that witnesses its own time offers an
    /// older lower bound and no upper bound. The settlement of a due counter is judged at
    /// the lower bound and would be refused without cause, and an erase is stamped at the upper bound.
    pub fn needs_round(&self) -> bool { self.answers(Ask::Round) }

    /// Project the operation onto the sorts that [`sorts::answers`] judges.
    fn sort(&self) -> Sort {
        match self {
            Self::InstantSeries(_) => Sort::Series,
            Self::Erase(_) => Sort::Erase,
            Self::AddOwnerCounter(_) => Sort::AddCounter,
            Self::SettleOwnerCounter(_) => Sort::SettleCounter,
            Self::SetGlobal { .. } => Sort::Global,
            Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::DropTable { .. } | Self::Put { .. } | Self::Delete { .. } | Self::Retract { .. }
            | Self::RequireUnique(_) | Self::AtomicAdd(_)
            | Self::SweepExpired(_) | Self::ReclaimBounds(_) | Self::SeedBound(_) | Self::ActivateIndexStage(_) => sorts::writer_sort(self.upkeep()),
        }
    }

    fn upkeep(&self) -> Option<sorts::Upkeep> {
        use sorts::Upkeep;
        match self {
            Self::SweepExpired(_) => Some(Upkeep::Sweep),
            Self::ReclaimBounds(_) => Some(Upkeep::Reclaim),
            Self::SeedBound(_) => Some(Upkeep::Seed),
            Self::ActivateIndexStage(_) => Some(Upkeep::ActivateStage),
            Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::DropTable { .. } | Self::Put { .. } | Self::Delete { .. } | Self::Retract { .. }
            | Self::RequireUnique(_) | Self::AtomicAdd(_) | Self::InstantSeries(_) | Self::Erase(_)
            | Self::AddOwnerCounter(_) | Self::SettleOwnerCounter(_) | Self::SetGlobal { .. } => None,
        }
    }

    pub fn answers(&self, ask: Ask) -> bool { sorts::answers(self.sort(), ask) }

    /// The rows that the judge may end for this operation, by storage key, and the table that it drops, without a key.
    fn ends(&self) -> Vec<(TableName, Option<Vec<u8>>)> {
        match self {
            Self::Delete { table, key, .. } | Self::Retract { table, key, .. } =>
                vec![(table.clone(), Some(key.encoded()))],
            Self::DropTable { table, .. } => vec![(table.clone(), None)],
            Self::SweepExpired(entries) => entries.iter().map(|entry| (entry.table.clone(), Some(entry.key.clone()))).collect(),
            Self::ReclaimBounds(rows) => rows.iter().map(|row| (row.table.clone(), Some(row.key.clone()))).collect(),
            Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::ActivateIndexStage(_) | Self::Put { .. } | Self::AtomicAdd(_) | Self::Erase(_) | Self::InstantSeries(_)
            | Self::SeedBound(_) | Self::RequireUnique(_) | Self::SetGlobal { .. }
            | Self::AddOwnerCounter(_) | Self::SettleOwnerCounter(_) => Vec::new(),
        }
    }

    /// The table definition carried by a schema mutation.
    pub fn definition(&self) -> Option<&TableDef> {
        match self {
            Self::Define(def) | Self::DefineGoverned { def, .. } | Self::DefineWithCoverage { def, .. } => Some(def),
            _ => None,
        }
    }
}

/// An exact ordered-index tuple in one partition, judged at commit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct UniqueCondition {
    pub table: TableName,
    pub index: String,
    pub partition_key: Vec<u8>,
    pub values: Vec<TypedValue>,
}

/// A count over an exact ordered-index prefix at the assigned instant.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct UniqueRead {
    pub table: TableName,
    pub projection: Digest,
    pub prefix: Vec<u8>,
    pub time: Timestamp,
    pub sliced: bool,
}

/// The receipt scope reserved for system sweeps. Every principal's scope is its domain-separated receipt namespace.
pub const SWEEP_PRINCIPAL: Digest = *b"rtdb.typed.v1/expiry-sweep\0\0\0\0\0\0";

/// Bounds the point reads and writes of a sweep batch. Each entry can write at most three row effects.
pub const SWEEP_PAGE_SIZE: usize = 64;

/// One bounded attempt per maintenance page. The nonce comes from the host,
/// never from the contents of rows that a later erasure may retire.
pub fn maintenance_key(
    lower: Timestamp, history: std::time::Duration, nonce: impl AsRef<[u8]>,
) -> AnomalyResult<RetryIdentity> {
    let span = history.min(std::time::Duration::from_secs(60)).as_micros() as i64;
    RetryIdentity::bounded(Timestamp(lower.0.saturating_add(span)), nonce)
}

/// A bound ledger row the writer nominates for reclamation, by its table and storage key.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct LedgerRow {
    pub table: TableName,
    pub key: Vec<u8>,
}

/// Bounds the rows one page of a bound's seeding counts.
pub const SEED_PAGE_SIZE: usize = 256;

/// The next rows of a table a seeded bound counts. The page is judged only at the decision it was read at, so `keys` are every row
/// stored after `after`, up to `through` or to the table's end without one.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundSeedPage {
    pub table: TableName,
    pub index: String,
    pub generation: u64,
    /// The log position of the predecessor the rows were read at.
    pub basis: u64,
    pub after: Option<Vec<u8>>,
    pub through: Option<Vec<u8>>,
    pub keys: Vec<Vec<u8>>,
}

impl BoundSeedPage {
    fn valid(&self) -> bool {
        let bounds_non_empty = [&self.after, &self.through].into_iter().flatten().all(|key| !key.is_empty());
        let lies_between = page::lies_between(self.after.as_ref(), &self.keys, self.through.as_ref(), &|a: &Vec<u8>, b: &Vec<u8>| a < b);
        submit_step::valid_seed_page(self.keys.len(), SEED_PAGE_SIZE, bounds_non_empty, lies_between)
    }
}

/// An expiry-index entry nominated by the writer, identified by its table, storage key and absolute expiry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ExpiryEntry {
    pub table: TableName,
    pub key: Vec<u8>,
    pub expires: i64,
}

/// Byte, mutation and guard limits owned by the write path.
/// The history window is not counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitEnvelope {
    pub max_guards: u32,
    pub max_mutations: u32,
    pub max_bytes: u32,
    pub max_bytes_per_operation: u32,
}

const MAX_SUBMIT_RECORDS: u32 = 4096;

impl SubmitEnvelope {
    /// An epoch premise uses the smaller envelope even for a single operation.
    pub fn limits(expects_versions: bool) -> Self {
        if expects_versions { SUBMIT_ENVELOPE } else { SUBMIT_BATCH }
    }
}

/// The limits of the erases of one batch and of a batch under an epoch premise.
pub const SUBMIT_ENVELOPE: SubmitEnvelope = SubmitEnvelope {
    max_guards: MAX_SUBMIT_RECORDS / 2,
    max_mutations: MAX_SUBMIT_RECORDS - MAX_SUBMIT_RECORDS / 2,
    max_bytes: rtdb_storage_encoding::read_token::READ_ENVELOPE_BYTES as u32,
    max_bytes_per_operation: 2 * 1024 * 1024,
};

/// The limits of one logical batch, the same in every host. Its one decision is one log record, whatever its size.
/// A host charges the memory of a call for a multiple of these bytes, so a higher limit needs a larger budget there.
pub const SUBMIT_BATCH: SubmitEnvelope = SubmitEnvelope {
    max_guards: 4 * SUBMIT_ENVELOPE.max_guards,
    max_mutations: 4 * SUBMIT_ENVELOPE.max_mutations,
    max_bytes: 2 * SUBMIT_ENVELOPE.max_bytes,
    max_bytes_per_operation: SUBMIT_ENVELOPE.max_bytes_per_operation,
};

/// Physical storage addresses in this batch.
pub fn row_addresses<'a>(ops: impl IntoIterator<Item = &'a Mutation>) -> BTreeSet<(TableName, Vec<u8>)> {
    let mut rows = BTreeSet::new();
    for op in ops { add_rows(op, &mut rows); }
    rows
}

/// The one row that `op` names. The pages of the writer's upkeep name many ([`add_rows`]).
fn named_row(op: &Mutation) -> Option<(TableName, Vec<u8>)> {
    match op {
        Mutation::Put { table, row } => Some((table.clone(), row.key.encoded())),
        Mutation::Delete { table, key, .. } | Mutation::Retract { table, key, .. } => Some((table.clone(), key.encoded())),
        Mutation::InstantSeries(edit) => Some((edit.table.clone(), row_key(&edit.place, &edit.series_id))),
        Mutation::AtomicAdd(d) => Some((d.table.clone(), d.key.encoded())),
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
        | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::RequireUnique(_)
        | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        => None,
    }
}

fn add_rows(op: &Mutation, rows: &mut BTreeSet<(TableName, Vec<u8>)>) {
    rows.extend(named_row(op));
    match op {
        Mutation::SweepExpired(entries) => rows.extend(entries.iter().map(|entry| (entry.table.clone(), entry.key.clone()))),
        Mutation::ReclaimBounds(nominated) => add_reclaimed_rows(nominated, rows),
        Mutation::SeedBound(page) => {
            rows.insert((rtdb_bounds::bound::bound_seeds_table().table, rtdb_bounds::bound::seed_key(&page.table, &page.index, page.generation)));
            rows.extend(page.keys.iter().map(|key| (page.table.clone(), key.clone())));
        }
        Mutation::Put { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::InstantSeries(_)
        | Mutation::AtomicAdd(_)
        | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::RequireUnique(_)
        | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        => {}
    }
}

/// Each row is deleted only under the end of its generation.
fn add_reclaimed_rows(nominated: &[LedgerRow], rows: &mut BTreeSet<(TableName, Vec<u8>)>) {
    for row in nominated {
        rows.insert((row.table.clone(), row.key.clone()));
        rows.extend(rtdb_bounds::bound::end_key(&row.table, &row.key).map(|end| (rtdb_bounds::bound::bound_ends_table().table, end)));
    }
}

/// The one table that `op` names. The operations that touch tables of the kernel beside it are in [`add_tables`].
fn named_table(op: &Mutation) -> Option<&TableName> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => Some(&def.table),
        Mutation::DropTable { table, .. } | Mutation::Put { table, .. } | Mutation::Delete { table, .. }
        | Mutation::Retract { table, .. } => Some(table),
        Mutation::AtomicAdd(d) => Some(&d.table),
        Mutation::InstantSeries(edit) => Some(&edit.table),
        Mutation::ActivateIndexStage(expiry) => Some(&expiry.table),
        Mutation::RequireUnique(condition) => Some(&condition.table),
        Mutation::Erase(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
        | Mutation::SettleOwnerCounter(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_)
        | Mutation::SeedBound(_) => None,
    }
}

fn add_tables(op: &Mutation, tables: &mut BTreeSet<TableName>) {
    tables.extend(named_table(op).cloned());
    match op {
        Mutation::SweepExpired(entries) => tables.extend(entries.iter().map(|entry| entry.table.clone())),
        Mutation::ReclaimBounds(rows) => {
            tables.insert(rtdb_bounds::bound::bound_ends_table().table);
            tables.extend(rows.iter().map(|row| row.table.clone()));
        }
        Mutation::SeedBound(page) => tables.extend([page.table.clone(), rtdb_bounds::bound::bound_seeds_table().table]),
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::DropTable { .. } | Mutation::Put { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::AtomicAdd(_)
        | Mutation::InstantSeries(_) | Mutation::ActivateIndexStage(_) | Mutation::RequireUnique(_)
        | Mutation::Erase(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
        | Mutation::SettleOwnerCounter(_) => {}
    }
}

/// Units carried by new row bytes or by a removal.
pub fn new_units<'a>(ops: impl IntoIterator<Item = &'a Mutation>) -> BTreeSet<Vec<u8>> {
    let mut units = BTreeSet::new();
    for op in ops {
        match op {
            Mutation::Put { row, .. } => units.extend(row.units.iter().cloned()),
            Mutation::Delete { units: carried, .. } | Mutation::Retract { units: carried, .. } => units.extend(carried.iter().cloned()),
            Mutation::InstantSeries(edit) => units.extend(edit.units().into_iter().flatten().cloned()),
            Mutation::Erase(_) | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
            | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. }
            | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
            | Mutation::RequireUnique(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
            | Mutation::SettleOwnerCounter(_) | Mutation::AtomicAdd(_) => {}
        }
    }
    units
}

/// The units that `op` names for the rows it writes or removes, or that it closes.
pub fn supplied_units(op: &Mutation) -> Option<&BTreeSet<Vec<u8>>> {
    match op {
        Mutation::Put { row, .. } => Some(&row.units),
        Mutation::Delete { units, .. } | Mutation::Retract { units, .. } => Some(units),
        Mutation::InstantSeries(edit) => edit.units(),
        Mutation::Erase(erase) => Some(&erase.scope_keys),
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. }
        | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::RequireUnique(_)
        | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        | Mutation::AtomicAdd(_) => None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Submit {
    pub database_id: [u8; 32],
    pub retry_key: RetryIdentity,
    pub guards: Vec<Guard>,
    pub ops: Vec<Mutation>,
    pub within: Option<HistoryWindow>,
    /// The requester's random value for this retry key. The commitments that outlive the submission hide its parts exactly
    /// when it has one. Another value, or none, under the same key is another submission.
    #[serde(skip)]
    pub blinding: Option<Blinding>,
}

impl Submit {
    pub fn resolve_literal_unions(&mut self) {
        for guard in &mut self.guards { guard.resolve_literal_union(); }
    }

    pub fn all_guards(&self) -> impl Iterator<Item = &Guard> { self.guards.iter() }

    pub fn incompatible_definition(&self, table: &TableName) -> Option<Refusal> {
        let mutation = self.ops.iter().position(|op| op.definition().is_some_and(|def| def.table == *table))?;
        let refusal = Refusal::IncompatibleDefinition { mutation, table: table.clone() };
        Some(refusal)
    }

    pub fn decision_records(&self) -> usize {
        submit_step::decision_record_total(self.guards.len(), self.ops.len())
    }

    pub fn all_ops(&self) -> impl Iterator<Item = &Mutation> {
        self.ops.iter()
    }

    /// Whether an operation of the batch answers `ask`.
    fn asks(&self, ask: Ask) -> bool { self.all_ops().any(|op| op.answers(ask)) }

    /// The ordinal of the first operation of the batch that answers `ask`.
    fn names(&self, ask: Ask) -> Option<usize> { self.all_ops().position(|op| op.answers(ask)) }

    /// Whether it carries one operation and nothing besides.
    fn is_alone(&self) -> bool { page::is_alone(self.ops.len(), self.guards.len(), self.within.is_some()) }

    /// Every typed table the submission names, its registry included where it defines or drops one.
    pub fn tables(&self) -> BTreeSet<TableName> {
        let mut tables = BTreeSet::new();
        tables.extend(self.all_guards().filter_map(|guard| Some(guard.predicate()?.table.clone())));
        for op in self.all_ops() { add_tables(op, &mut tables); }
        tables
    }

    /// Every definition target in the batch.
    pub fn definitions(&self) -> impl Iterator<Item = &TableDef> {
        self.all_ops().filter_map(|op| match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => Some(def),
            _ => None,
        })
    }

    /// Whether the batch erases by unit, which reads every typed table's versions of the erased units.
    pub fn erases(&self) -> bool { self.asks(Ask::Erase) }

    pub fn owner_counter_settlement(&self) -> Option<&rtdb_bounds::owner_counter::Settlement> {
        match self.ops.as_slice() {
            [Mutation::SettleOwnerCounter(settlement)] => Some(settlement),
            _ => None,
        }
    }

    pub fn sets_global(&self) -> bool { self.asks(Ask::Global) }

    /// Globals and owner counters require both database read and write authority.
    pub fn admits_unlabelled_writes(&self, visibility: &rtdb_domain::scope::DecisionScope) -> bool {
        scope_ceiling::admits(self.asks(Ask::Unlabelled), visibility.require_read().is_ok(), visibility.may_write())
    }

    pub fn adds_owner_counters(&self) -> bool { self.asks(Ask::OwnCounter) }

    /// The units the batch erases.
    pub fn erased_units(&self) -> BTreeSet<Vec<u8>> {
        self.all_ops().filter_map(|op| match op {
            Mutation::Erase(erase) => Some(erase.scope_keys.iter().cloned()),
            _ => None,
        }).flatten().collect()
    }

    /// Every unit supplied by a put or a removal.
    /// The live rows an add moves carry their current units, which the add reads at the head.
    pub fn put_units(&self) -> BTreeSet<Vec<u8>> {
        new_units(self.all_ops())
    }

    /// Visits every unit carried by new row bytes or a removal, borrowing each unit slice without building a set.
    pub fn visit_put_units(&self, mut f: impl FnMut(&[u8])) {
        for op in self.all_ops() {
            match op {
                Mutation::Put { row, .. } => {
                    for unit in &row.units { f(unit); }
                }
                Mutation::Delete { units: carried, .. } | Mutation::Retract { units: carried, .. } => {
                    for unit in carried { f(unit); }
                }
                Mutation::InstantSeries(edit) => {
                    if let Some(units) = edit.units() {
                        for unit in units { f(unit); }
                    }
                }
                Mutation::Erase(_) | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
                | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. }
                | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
                | Mutation::RequireUnique(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
                | Mutation::SettleOwnerCounter(_) | Mutation::AtomicAdd(_) => {}
            }
        }
    }

    /// Every row that the judge may end ([`Mutation::ends`]).
    pub fn removable(&self) -> BTreeSet<(TableName, Option<Vec<u8>>)> { self.all_ops().flat_map(Mutation::ends).collect() }

    /// Every row an add, a put or a delete reads at the head, by storage key.
    pub fn rows(&self) -> BTreeSet<(TableName, Vec<u8>)> {
        row_addresses(self.all_ops())
    }

    /// Visits every row address an add, put, delete, or upkeep op reads at the head without allocating a set.
    pub fn visit_rows(&self, mut f: impl FnMut(&TableName, &[u8])) {
        use rtdb_storage_encoding::row_key::with_row_key;
        for op in self.all_ops() {
            match op {
                Mutation::Put { table, row } => with_row_key(&row.key.prefix, &row.key.suffix, |k| f(table, k)),
                Mutation::Delete { table, key, .. } | Mutation::Retract { table, key, .. } => {
                    with_row_key(&key.prefix, &key.suffix, |k| f(table, k))
                }
                Mutation::InstantSeries(edit) => with_row_key(&edit.place, &edit.series_id, |k| f(&edit.table, k)),
                Mutation::AtomicAdd(d) => with_row_key(&d.key.prefix, &d.key.suffix, |k| f(&d.table, k)),
                Mutation::SweepExpired(entries) => {
                    for entry in entries { f(&entry.table, &entry.key); }
                }
                Mutation::ReclaimBounds(nominated) => {
                    let ends_table = rtdb_bounds::bound::bound_ends_table().table;
                    for row in nominated {
                        f(&row.table, &row.key);
                        if let Some(end) = rtdb_bounds::bound::end_key(&row.table, &row.key) {
                            f(&ends_table, &end);
                        }
                    }
                }
                Mutation::SeedBound(page) => {
                    let seeds_table = rtdb_bounds::bound::bound_seeds_table().table;
                    let seed_key = rtdb_bounds::bound::seed_key(&page.table, &page.index, page.generation);
                    f(&seeds_table, &seed_key);
                    for key in &page.keys { f(&page.table, key); }
                }
                Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
                | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::RequireUnique(_)
                | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => {}
            }
        }
    }

    /// A sweep page under `retry_key`. It is decided from the versions stored at its own time, so a page ordered again under
    /// another key removes no row that a later write has extended.
    pub fn sweep(database_id: [u8; 32], retry_key: RetryIdentity, mut entries: Vec<ExpiryEntry>) -> Self {
        entries.sort();
        entries.dedup();
        Self {
            blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::SweepExpired(entries)], within: None,
        }
    }

    /// The entries of a nonempty, bounded, canonical sweep with no user operations or conditions.
    pub fn sweep_entries(&self) -> Option<&[ExpiryEntry]> {
        let [Mutation::SweepExpired(entries)] = self.ops.as_slice() else { return None };
        let header_ok = self.is_alone() && page::is_filled(entries.len(), SWEEP_PAGE_SIZE);
        let valid_keys = entries.iter().all(|entry| rtdb_storage_encoding::row_key::split_key(&entry.key).is_some_and(|(place, id)| {
            submit_step::valid_sweep_key_parts(place.len(), id.len(), rtdb_schema::model::MAX_KEY_BYTES)
        }));
        let ok = submit_step::admits_canonical_page(
            header_ok, true,
            page::ascends(entries, &|earlier: &ExpiryEntry, later: &ExpiryEntry| earlier < later), valid_keys,
        );
        ok.then_some(entries)
    }

    /// A reclamation page under `retry_key`. It deletes only rows still stored of a generation that has ended, and no generation
    /// begins twice, so a page ordered again under another key deletes nothing else.
    pub fn reclaim_bounds(database_id: [u8; 32], retry_key: RetryIdentity, mut rows: Vec<LedgerRow>) -> Self {
        rows.sort();
        rows.dedup();
        Self {
            blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::ReclaimBounds(rows)], within: None,
        }
    }

    /// The rows of a nonempty, bounded, canonical reclamation page with no user operations or conditions.
    pub fn bound_reclaim(&self) -> Option<&[LedgerRow]> {
        let [Mutation::ReclaimBounds(rows)] = self.ops.as_slice() else { return None };
        let ok = submit_step::admits_canonical_page(
            self.is_alone(), page::is_filled(rows.len(), SWEEP_PAGE_SIZE),
            page::ascends(rows, &|earlier: &LedgerRow, later: &LedgerRow| earlier < later),
            rows.iter().all(|row| rtdb_bounds::bound::end_key(&row.table, &row.key).is_some()),
        );
        ok.then_some(rows)
    }

    /// The ordinal of an operation of the batch that reclaims bound rows, which only the writer's page carries, alone.
    pub fn names_bound_reclaim(&self) -> Option<usize> {
        self.names(Ask::Reclaim)
    }

    /// A seeding page under `retry_key`. Its own mark is the seed row: a page counts only where that row stands at the page's
    /// start, so a page ordered again under another key counts no row twice.
    pub fn seed_bound(database_id: [u8; 32], retry_key: RetryIdentity, page: BoundSeedPage) -> Self {
        Self {
            blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::SeedBound(page)], within: None,
        }
    }

    /// The canonical seeding page of a submission that carries nothing else.
    pub fn bound_seed(&self) -> Option<&BoundSeedPage> {
        let [Mutation::SeedBound(page)] = self.ops.as_slice() else { return None };
        (self.is_alone() && page.valid()).then_some(page)
    }

    /// The ordinal of an operation of the batch that seeds a bound, which only the writer's page carries, alone.
    pub fn names_bound_seed(&self) -> Option<usize> {
        self.names(Ask::Seed)
    }

    pub fn activate_index_stage(database_id: [u8; 32], expiry: rtdb_domain::typed_tables::IndexActivation, attempt: [u8; 32]) -> Self {
        // The exact stage check makes retries idempotent even after the first receipt has retired.
        let mut front = [0; 30];
        front.copy_from_slice(&attempt[..30]);
        let payload = rtdb_value::codec::image(&stored::StageExpiry { stamp: expiry.stamp, attempt: front });
        #[allow(clippy::expect_used, reason = "The payload starts with a one, so it is not the zero payload that a perpetual key refuses.")]
        let retry_key = RetryIdentity::perpetual(payload).expect("index stage expiry payload is 63 non-zero bytes");
        Self {
            blinding: None,
            database_id, retry_key, guards: Vec::new(), within: None,
            ops: vec![Mutation::ActivateIndexStage(expiry)],
        }
    }

    pub fn index_activation(&self) -> Option<&rtdb_domain::typed_tables::IndexActivation> {
        let [Mutation::ActivateIndexStage(expiry)] = self.ops.as_slice() else { return None; };
        let RetryIdentity::Perpetual(perpetual) = &self.retry_key else { return None; };
        let named = rtdb_value::codec::read_image(perpetual.payload()).is_ok_and(|key: stored::StageExpiry| key.stamp == expiry.stamp);
        submit_step::admits_stage_expiry(self.is_alone(), named).then_some(expiry)
    }

    pub fn names_index_activation(&self) -> Option<usize> {
        self.names(Ask::ActivateStage)
    }

    /// The ordinal of an operation of the batch that sweeps, which only the writer's sweep carries, alone.
    pub fn names_sweep(&self) -> Option<usize> {
        self.names(Ask::Sweep)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Head {
    pub cut: LogCut,
    pub time: Option<Timestamp>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    OutsideWindow(WindowSide),
    #[serde(skip)]
    GlobalChanged,
    #[serde(skip)]
    GlobalChangedAt { guard: usize },
    NotAfterPredecessor { predecessor: Timestamp },
    LeadsTooFar,
    ClockExhausted,
    BasisRetired { guard: usize, floor: Version },
    BasisAfterPredecessor { guard: usize, predecessor: Version },
    AssertFailed {
        guard: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        competitor: Option<u64>,
    },
    CounterBound { mutation: usize },
    CounterType { mutation: usize },
    /// Mutation `mutation` puts a zero vector into a column that an index searches by cosine distance, active or staged, or
    /// defines such an index over one that this batch puts or a column fills in. A zero vector has no distance to anything, so
    /// a search would leave its row out. A column without such an index takes it.
    ZeroVector { mutation: usize },
    /// Put `mutation` expires at or before commit time.
    Expired { mutation: usize },
    /// A guard, mutation or condition names a table no definition holds.
    UnknownTable { table: TableName },
    /// A uniqueness check needs a pending index whose coverage is incomplete.
    IndexBuilding { mutation: usize, coverage: SectionCoverage },
    /// A guard's predicate, a put's row or a definition does not fit its table.
    InvalidMutation { mutation: usize },
    /// A definition changes a defined table in a way that would discard or reinterpret its stored values.
    IncompatibleDefinition { mutation: usize, table: TableName },
    RetryUnverifiable { position: Version },
    KeyConflict,
    KeyExpired,
    InvalidKey,
    /// The batch's operation `mutation` puts a row whose units include `unit`, which an erase at or before the
    /// batch's position closed, its own erases included ([`crate::erased_units`]).
    Erased { mutation: usize, unit: Vec<u8> },
    #[serde(skip)]
    HistoryRegressed { head: Head },
    EvidenceUnavailable,
    /// The stored rows of `table` contradict each other or do not decode. The same request finds the same rows, so a retry does
    /// not help. The writer answers it as a fault of the server that applied nothing.
    #[serde(skip)]
    StoredContradiction { table: TableName },
    #[serde(skip)]
    ProtectedRowUnreadable,
    /// The witness or the held answer of `guard` can't be judged. `answer_floor` is the lowest position whose answers can
    /// still be held, where the answer is older than that.
    #[serde(skip)]
    InvalidReadWitness { guard: usize, answer_floor: Option<Version> },
    #[serde(skip)]
    ErasedAggregateField,
    /// The predicate of a guard compares a column with an operand of another kind. The detail names the guard, the column
    /// and both kinds.
    #[serde(skip)]
    InvalidPredicate { detail: String },
    /// An embedded public submission must wait for an earlier public reservation.
    #[serde(skip)]
    ReservationDeferred { until: Timestamp },
    /// A write would take a declared total above its bound's maximum (SHARD-v2 R59, R45): judged at the commit, only after every
    /// other owner's headroom was folded back at one cut. It names the bound and carries the one fit/full bit, nothing of the total
    /// ([`Capacity`]).
    CapacityExceeded(Box<Capacity>),
    Unauthorized,
    #[serde(skip)]
    Unsupported { feature: Cow<'static, str> },
    /// Not an answer: the judge needs the bound rows at these storage keys, which the predecessor has not read. The resolver reads
    /// them and judges again at the same cut, so the outcome is the serial one (SHARD-v2 R59).
    #[serde(skip)]
    BoundUnread { keys: Vec<(TableName, Vec<u8>)> },
    /// More than one holder of the submitted unique index tuple would survive ordering.
    Duplicate {
        table: TableName,
        index: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mutation: Option<usize>,
    },
    /// The writer cannot observe the domain of an ordered constraint or condition.
    #[serde(skip)]
    ConstraintAboveWriter,
    /// The judge needs this exact signed-prefix count at the same predecessor.
    #[serde(skip)]
    UniqueUnread(BTreeSet<UniqueRead>),
    #[serde(skip)]
    IncarnationChanged,
}

impl Refusal {
    pub fn bound_denial(&self) -> Option<&CapacityDisclosure> {
        match self {
            Self::CapacityExceeded(capacity) => capacity.disclosure.as_ref(),
            _ => None,
        }
    }
}

/// What a capacity refusal says (SHARD-v2 R59, R45): the bound's identity, which the refused write itself supplied (the table it
/// writes, the bounded total's index, the values of the bound's scope columns), and the one fit/full bit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Capacity {
    /// `None` for a capacity condition that is no declared bound of a typed table.
    pub disclosure: Option<CapacityDisclosure>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapacityDisclosure {
    pub table: TableName,
    /// The bounded total's index.
    pub index: String,
    /// The values of the bound's `scope` columns in their declared order: the scope group the bound is held at.
    pub scope: Vec<TypedValue>,
    /// The fit/full bit (R45): `true` when the bound has no room for any positive spend, `false` when it has room, only less than
    /// the write asked for.
    pub full: bool,
    #[serde(default)]
    pub contributors: BoundContributors,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_crossing: Option<BoundCrossing>,
    /// The decided bound has no leased headroom: it takes charges at its parent, or it has no account yet.
    #[serde(default)]
    pub exact_bound: bool,
}

/// The first mutation whose signed prefix exceeds the available headroom of the refused group.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundCrossing {
    pub mutation_index: u32,
    pub headroom: u64,
}

/// Zero-based indices of mutations contributing to the refused debit.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundContributors {
    pub mutations: BTreeSet<u32>,
}

impl Capacity {
    /// The refusal of a spend of the bound `table`.`index` at `scope`, with the fit/full bit.
    pub fn refused(table: TableName, index: String, scope: Vec<TypedValue>, full: bool) -> Refusal {
        Self::with_contributors(table, index, scope, full, BoundContributors::default(), None, false)
    }

    pub fn with_contributors(
        table: TableName, index: String, scope: Vec<TypedValue>, full: bool, contributors: BoundContributors,
        first_crossing: Option<BoundCrossing>, exact_bound: bool,
    ) -> Refusal {
        Refusal::CapacityExceeded(Box::new(Self {
            disclosure: Some(CapacityDisclosure { table, index, scope, full, contributors, first_crossing, exact_bound }),
        }))
    }
}

/// The effect of one applied atomic add.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AddResult {
    /// Zero-based index in the submitted mutations.
    pub mutation_ordinal: u32,
    pub effective_delta: i64,
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure;
pub use erasure::{erasure_at, erasure_bytes, erasure_id, erasure_of};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Recorded {
    Applied {
        head: Head,

        batch_digest: Digest,
        adds: Vec<AddResult>,
        erasures: Vec<[u8; 16]>,
    },
    Refused {
        head: Head,
        cause: Refusal,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedReceipt<R> {
    Comparable {
        fingerprint: Digest,
        recorded: R,
    },
    Redacted {
        position: Version,
    },
    Expired,
}

/// A stored version's time and transaction version, followed by its ordinal within that commit.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct VersionAt {
    pub system_from: Timestamp,
    pub version: u64,
    pub ordinal: u64,
}

impl From<VersionAt> for VersionName {
    fn from(at: VersionAt) -> Self { Self { time: at.system_from.0, version: at.version, ordinal: at.ordinal } }
}

/// The ends that the stored versions of one row have, for an erase of some of them. The `expires` table has one entry for each
/// end, whichever versions had it, and the entry names the row's key.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowEnds {
    /// Of the versions that the erase can name. One without an end is not listed.
    pub held: Vec<Ending>,
    /// Those of `held` that a version has which the erase can not name, a superseded one too.
    pub kept: BTreeSet<i64>,
}

impl RowEnds {
    /// The ends whose entries go when `erased` go, where `put` are the ends that the same batch gives the row
    /// ([`ends_taken`]).
    pub fn taken(&self, erased: impl IntoIterator<Item = VersionAt>, put: impl IntoIterator<Item = i64>) -> BTreeSet<i64> {
        if self.held.is_empty() { return BTreeSet::new(); }
        let erased: Vec<VersionName> = erased.into_iter().map(VersionName::from).collect();
        let kept: Vec<i64> = self.kept.iter().copied().chain(put).collect();
        ends_taken(&self.held, &kept, &erased).into_iter().collect()
    }
}

/// One stored version of a typed row that carries an erased unit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnitVersion {
    pub table: TableName,
    /// The storage key of the row it is a version of.
    pub key: Vec<u8>,
    pub version: VersionAt,
    pub units: BTreeSet<Vec<u8>>,
    pub expires: Option<i64>,
}

/// Changes at a guard's places after its basis, including whole-table changes (restore or schema).
/// For this guard, an identical image already recorded at an earlier or equal in-window position
/// also witnesses its subsequent removal. Never reuse that summary for a different basis.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TableChanges {
    pub images: Vec<(Version, Row)>,
    /// A selected address and valid slice whose image an ordered erase removed.
    pub redacted: Option<Version>,
    pub wholesale: Option<Version>,
    /// The versions that were live at the basis's time and carry an expiry, with every one that both the basis and the
    /// predecessor show: each that the guard's predicate matches and that has expired by the commit's time went absent
    /// without a write. One that only the basis shows is an image of its change.
    pub expiring: Vec<Row>,
}

impl TableChanges {
    /// An overwrite removes the original slice and can create two new slices.
    /// Filters may inspect either endpoint, even when the payload stays the same.
    pub fn overwrite(&mut self, at: Version, before: Row, edit: rtdb_schema::model::ValidTime) {
        let Some(edges) = before.valid.overwrite_edges(edit) else { return; };
        for valid in edges.into_iter().flatten() {
            self.images.push((at, Row { valid, ..before.clone() }));
        }
        self.images.push((at, before));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeError {
    /// The changes after the basis can no longer be told, and never will be. A guard at `floor` or after it is judged.
    Retired { floor: Version },
    /// The evidence could not be gathered. The same request may be answered later.
    Unavailable,
}

impl ChangeError {
    /// The history after `since` cannot tell what changed by `head`, the predecessor judged.
    pub fn untold(since: Version, head: Version) -> Self {
        match window_step::newer_basis(since.0, head.0) {
            Some(basis) => Self::Retired { floor: Version(basis) },
            None => Self::Unavailable,
        }
    }
}

mod evidence;
pub use evidence::Evidence;

impl Evidence {
    fn evidence_kind(&self) -> submit_step::EvidenceKind {
        use submit_step::EvidenceKind;

        match self {
            Self::Applied { .. } => EvidenceKind::Applied,
            Self::Validated { .. } => EvidenceKind::Validated,
            Self::Refused(_) => EvidenceKind::Refused,
            Self::Unrecorded(Refusal::IncarnationChanged) => EvidenceKind::IncarnationChanged,
            Self::Unrecorded(_) => EvidenceKind::OtherUnrecorded,
        }
    }

    pub fn applied(&self) -> bool {
        submit_step::is_applied(self.evidence_kind())
    }

    /// Whether the kept receipt of an erasing `submit` tells its holder nothing but where it was applied. The receipt holds
    /// the request's fingerprint and the batch digest beside the retry key both are taken over, so whoever reads it can
    /// test guesses of anything else the request names: a guard's comparand, a written or deleted row.
    /// So the request must be erases by unit and nothing else. Each erase's marker already keeps the digest of its unit.
    pub fn acknowledges_only(&self, submit: &Submit) -> bool {
        match self {
            Self::Applied { .. } => page::tells_only_its_cut(
                submit.guards.len(), submit.ops.iter().all(|op| op.answers(Ask::Erase)),
            ),
            Self::Refused(_) | Self::Validated { .. } | Self::Unrecorded(_) => false,
        }
    }

    /// An unrecorded stale-order refusal leaves prior use of the key indeterminate.
    pub fn prior_use_unknown(&self) -> bool {
        submit_step::prior_use_unknown(self.evidence_kind())
    }

    /// The enclosing receipt supplies the original head, never the retry's
    /// current head. Applied evidence must agree before it can be projected.
    pub fn matches_recorded_head(&self, original: Head) -> bool { self.reply_cut(original).is_some() }

    /// The cut a reply names for this evidence, held by the record at `record` ([`reply_cut::named`]).
    fn reply_cut(&self, record: Head) -> Option<Head> {
        let stands = match self {
            Self::Applied { head, .. } => reply_cut::Stands::At(*head),
            Self::Refused(_) => reply_cut::Stands::Silent,
            Self::Validated { .. } | Self::Unrecorded(_) => reply_cut::Stands::Unrecorded,
        };
        reply_cut::named(stands, record, Head::eq)
    }

    /// The recorded outcome. A refused batch takes its cut from the enclosing receipt.
    pub fn recorded(&self, head: Head) -> Option<Recorded> {
        let head = self.reply_cut(head)?;
        match self {
            Self::Applied { head: _, batch_digest, adds, erasures } => Some(Recorded::Applied {
                head, batch_digest: *batch_digest, adds: adds.clone(),

                erasures: erasures.clone(),
            }),
            Self::Refused(cause) => Some(Recorded::Refused { head, cause: cause.clone() }),
            Self::Validated { .. } | Self::Unrecorded(_) => None,
        }
    }
}

impl From<Recorded> for Evidence {
    fn from(recorded: Recorded) -> Self {
        match recorded {
            Recorded::Applied { head, batch_digest, adds, erasures } =>
                Self::Applied { head, batch_digest, adds, erasures },
            Recorded::Refused { cause, .. } => Self::Refused(cause),
        }
    }
}

/// The transaction key a submission's receipt is recorded under: `H(principal ‖ retry_key)`, as the adapter erase scopes its
/// own, in the class and under the horizon of `retry_key` ([`RetryIdentity::receipt`]).
#[allow(clippy::expect_used, reason = "A receipt refuses only the zero digest. No input is known to give it, and one key must not stand for another.")]
pub fn receipt_key(principal: &Digest, retry_key: &RetryIdentity) -> RetryIdentity {
    retry_key.receipt(b"rtdb.adapter.v1.submit\0", principal).expect("SHA-256 digest is non-zero")
}

/// The digest an applied receipt names its batch by: SHA-256 of the submit frame its record carries.
pub fn batch_digest(frame: &[u8]) -> Digest {
    Sha256::digest(frame).into()
}

/// How a recorded definition stands to the table it defines.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Lineage {
    /// The table starts empty, every column with it.
    Fresh,
    /// The definition evolves the defined table and keeps its rows.
    /// `added` is the stored position of each column an earlier batch's define added; `adds` are the columns this
    /// batch's defines added, which the batch's own position records. `staged` are the indexes the table stages
    /// ([`Defined::staged`]), and `bounds` the generation of each bound the definition keeps ([`Defined::bounds`]).
    Evolves {
        added: BTreeMap<String, u64>, adds: BTreeSet<String>, staged: Vec<rtdb_schema::model::StagedIndex>, bounds: BTreeMap<String, u64>,
    },
}

impl Lineage {
    pub fn evolves(&self) -> bool { matches!(self, Self::Evolves { .. }) }

    /// The defined table this lineage records for `def` at log position `position`.
    pub fn defined(&self, def: TableDef, position: u64, uncovered_fields: BTreeSet<String>) -> Defined {
        let mut defined = match self {
            Self::Fresh => Defined::fresh_at(def, position),
            Self::Evolves { added, adds, staged, bounds } => Defined {
                def,
                added: added.iter().map(|(name, at)| (name.clone(), *at)).chain(adds.iter().map(|name| (name.clone(), position))).collect(),
                staged: staged.clone(),
                bounds: bounds.clone(),
                uncovered_fields: BTreeSet::new(),
            },
        };
        defined.uncovered_fields = uncovered_fields;
        defined
    }
}

/// A predecessor event transferred from the signed expiry total into its carry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ExpiredEvent {
    pub key: Vec<u8>,
    pub version: rtdb_index::projection::VersionId,
    pub deadline: i64,
    pub group: Option<rtdb_index::kept_total::KeptGroup>,
}

/// Writes a value of a type with optional fields as its self-describing bytes, inside a form that is not.
mod self_describing {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::{DeserializeOwned, Error as _}, ser::Error as _};

    pub(super) fn serialize<T: Serialize, S: Serializer>(value: &T, into: S) -> Result<S::Ok, S::Error> {
        serde_json::to_vec(value).map_err(S::Error::custom)?.serialize(into)
    }

    pub(super) fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(from: D) -> Result<T, D::Error> {
        serde_json::from_slice(&Vec::<u8>::deserialize(from)?).map_err(D::Error::custom)
    }
}

/// One typed write a decided batch makes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Write {
    InstantSeries(rtdb_series::instant::Edit),
    /// Records the definition, with the table's [`Lineage`].
    Define {
        #[serde(with = "self_describing")]
        def: TableDef,
        #[serde(with = "self_describing")]
        lineage: Lineage,
        visibility: Option<rtdb_domain::scope::ScopeTagColumn>,
        uncovered_fields: BTreeSet<String>,
    },
    Drop(TableName),
    /// A whole row version, commit terms filled.
    Put { table: TableName, row: Row },
    /// Ends the row at storage key `key` over the indicated valid time. The removal depends on `units`.
    Delete { table: TableName, key: Vec<u8>, valid: DeleteValidTime, units: BTreeSet<Vec<u8>> },
    /// Ends the `expires` entries at `expiries` naming the row at storage key `key`, and touches no row: a sweep's
    /// ([`Mutation::SweepExpired`]), for a row it removes or a version no longer visible.
    EndExpiries { table: TableName, key: Vec<u8>, expiries: BTreeSet<i64> },
    /// The exact expired events whose signed entries this batch removes.
    FoldExpired { table: TableName, place: Vec<u8>, projection: Digest, events: BTreeSet<ExpiredEvent> },
    /// Erases exactly `versions` of the row at storage key `key`, the stored versions that carry an erased unit: each
    /// reads as a tombstone over its own valid-time slice from then on, and every other version of the row stays as it
    /// was. `units` are the erased units the row carried, whose unit index entries the erase ends. `ends_visible` is
    /// whether one of `versions` is the row's version visible at the batch's time, so that the row reads as absent then.
    /// `expiries` are the ends that no version left has ([`RowEnds::taken`]). Their `expires` entries name the row's key, so
    /// the erase takes them like those of its units.
    Erase {
        table: TableName, key: Vec<u8>, units: BTreeSet<Vec<u8>>, versions: Vec<VersionAt>, ends_visible: bool,
        expiries: BTreeSet<i64>,
    },
    SetGlobal { key: Vec<u8>, value_digest: Digest },
}

impl From<rtdb_bounds::bound::LedgerPut> for Write {
    fn from(put: rtdb_bounds::bound::LedgerPut) -> Self {
        let (table, row) = put.into_parts();
        Self::Put { table: table.table(), row }
    }
}

impl Write {
    /// The end of the row at `key` over all valid time, which leaves no older version of it to show or to keep. It names no
    /// unit, because no removal by a client asks for it.
    pub fn delete_ended(_ended: rtdb_bounds::bound::own_write::Ended, table: TableName, key: Vec<u8>) -> Self {
        Self::Delete { table, key, valid: DeleteValidTime::All, units: BTreeSet::new() }
    }
}

/// The valid-time interval the delete covers at the delete's system time.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum DeleteValidTime {
    FromCommit,
    All,
    Interval(rtdb_schema::model::ValidTime),
}

impl DeleteValidTime {
    /// What a delete of a row covers where its table has valid time or not.
    pub fn of(valid_time: bool) -> Self {
        match submit_step::delete_coverage(valid_time) {
            submit_step::DeleteCoverage::FromCommit => Self::FromCommit,
            submit_step::DeleteCoverage::All => Self::All,
        }
    }

    pub fn at(self, time: i64) -> rtdb_schema::model::ValidTime {
        match self {
            Self::FromCommit => edit_time::deleted(true, time),
            Self::All => edit_time::deleted(false, time),
            Self::Interval(valid) => valid,
        }
    }
}

impl Write {
    /// The row the write makes visible or ends, if it names one.
    pub fn row_key(&self) -> Option<(&TableName, Vec<u8>)> {
        match self {
            Self::Put { table, row } => Some((table, row.key())),
            Self::Delete { table, key, .. } | Self::Erase { table, key, .. } => Some((table, key.clone())),
            Self::Define { .. } | Self::Drop(_) | Self::EndExpiries { .. } | Self::FoldExpired { .. } | Self::SetGlobal { .. } | Self::InstantSeries(_) => None,
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upkeep_pages_keep_distinct_sorts_and_a_table_drop_is_plain() {
        let table = TableName::new("app", "notes").unwrap();
        let seed = BoundSeedPage {
            table: table.clone(), index: "by_id".into(), generation: 1, basis: 1, after: None, through: None, keys: Vec::new(),
        };
        let expiry = rtdb_domain::typed_tables::IndexActivation {
            table: table.clone(), name: "by_id".into(), declared_at_micros: 1, stamp: [1; 32],
        };
        assert_eq!(Mutation::SweepExpired(Vec::new()).sort(), Sort::Sweep);
        assert_eq!(Mutation::ReclaimBounds(Vec::new()).sort(), Sort::Reclaim);
        assert_eq!(Mutation::SeedBound(seed).sort(), Sort::Seed);
        assert_eq!(Mutation::ActivateIndexStage(expiry).sort(), Sort::ActivateStage);
        assert_eq!(Mutation::DropTable { table, permit: [0; 32] }.sort(), Sort::Plain);
    }

    #[test]
    fn every_row_mutation_targets_the_same_encoded_composite_key() {
        let table = TableName::new("app", "notes").unwrap();
        let key = rtdb_schema::model::PrimaryKey { prefix: vec![0, 5], suffix: vec![0, 6] };
        let row = PutRow {
            key: key.clone(), units: BTreeSet::new(), valid_from: None, valid_to: None,
            expires: None, columns: BTreeMap::new(),
        };
        let ops = [
            Mutation::Put { table: table.clone(), row },
            Mutation::Delete { table: table.clone(), key: key.clone(), units: BTreeSet::new() },
            Mutation::Retract { table: table.clone(), key: key.clone(), units: BTreeSet::new(), from: None, to: None },
            Mutation::AtomicAdd(AtomicAdd {
                table: table.clone(), key: key.clone(), column: "count".into(), delta: 1, min: None, max: None,
            }),
        ];
        for op in &ops {
            assert_eq!(named_row(op), Some((table.clone(), key.encoded())));
        }
        assert_eq!(row_addresses(&ops), BTreeSet::from([(table, key.encoded())]));
    }

    #[test]
    fn an_erase_needs_a_round_and_a_plain_write_does_not() {
        let table = TableName::new("app", "notes").unwrap();
        let row = PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"a".to_vec() }, units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::new(),
        };
        assert!(!Mutation::Put { table: table.clone(), row: row.clone() }.needs_round());
        assert!(Mutation::Erase(EraseScope { scope_keys: BTreeSet::new() }).needs_round());
    }

    /// ix-placeset SHARD handoff (R43, R57 §3): the owners' parts of one indexed guard fold into one deduplicated destination set,
    /// an owner with no member adds none, and the registry evidence stays the deciding owner's.
    #[test]
    fn owner_parts_of_an_indexed_guard_union_their_destinations_once() {
        use rtdb_read::filter::{Filter, KeySource, KeyInputs, ValidSelect};

        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 3), system_time: Timestamp(30) };
        let guard = |destinations: &[&[u8]]| Predicate {
            table: TableName { schema: "public".into(), name: "notes".into() },
            partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::KeyIn {
                union: KeyInputs::new(destinations.iter().map(|place| KeySource::Literal(place.to_vec()))).unwrap(),
                residual: None,
            }),
        };
        let part = |destinations: &[&[u8]]| IndexedGuardBasis::capture(
            &guard(destinations), cut, 1, &ScopeFilter::Database,
            |_, _| unreachable!("an exact destination reads no registry"),
        ).unwrap();
        let mut deciding = part(&[b"a", b"b"]);
        let evidence = deciding.registry.cut();
        deciding.absorb(part(&[b"b", b"c"]));
        deciding.absorb(IndexedGuardBasis { data: None, ..part(&[b"z"]) });
        assert_eq!(deciding.data.as_ref().unwrap().partition_in, BTreeSet::from([b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]));
        assert_eq!(deciding.registry.cut(), evidence);

        let mut empty = IndexedGuardBasis { data: None, ..part(&[b"z"]) };
        empty.absorb(part(&[b"c"]));
        assert_eq!(empty.data.unwrap().partition_in, BTreeSet::from([b"c".to_vec()]), "an owner with no member takes the next owner's");
    }
}
