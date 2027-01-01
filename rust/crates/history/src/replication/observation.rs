//! Owner-side observations of place-governed tables at an admitted database cut.
//! A capture and its erasure guard must remain live through release.
use std::collections::{BTreeMap, BTreeSet};
use bincode::Options;
use crate::archive::{Digest, Refusal, RowKey, Relation, SourceTip};
use rtdb_domain::closure_scope::ClosureScope;
use rtdb_storage_encoding::{coord::TimedCut, key_id::KeyId};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use rtdb_schema::model::{Row as TypedRow, TableDef, TableName, ValidMode};
use super::{Continuation, Frontier, replication_w33_step::{is_span, names_relations}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observation_step;
use observation_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observation_w40_step;
use observation_w40_step as paging;

const MAX_BYTES: usize = 256 << 20;
/// How many units a tip may depend on.
const MAX_UNITS: usize = MAX_BYTES / 32;
/// A larger set of changed ids is read by the bounded scan, avoiding an oversized IN filter.
const MAX_NAMED_IDS: usize = 64;

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_BYTES as u64).reject_trailing_bytes()
}

/// Whole rows at one place, across all valid times. The capture owns the cursor format.
pub struct Population<'a, Cursor> {
    pub table: &'a TableName,
    pub place: &'a [u8],
    pub ids: Option<&'a BTreeSet<Vec<u8>>>,
    pub after: Option<&'a Cursor>,
}

/// Storage facts from exactly one admitted observation. Missing history may
/// only be reported as absence when collected. Read errors must propagate.
pub trait Capture: Sync {
    type Cursor: Eq + Send + Sync;

    fn frontier(&self) -> Frontier;
    /// The complete lineage closure revision at this same admitted head.
    fn closure_revision(&self) -> Digest;

    /// A source without a finer conservative projection uses the full stamp.
    fn closure_coverage(&self, _basis: &ClosureBasis) -> Digest { self.closure_revision() }
    fn closed(&self, dependencies: &BTreeSet<Digest>) -> Result<BTreeSet<Digest>, Refusal>;
    fn ancestry(&self, position: u64) -> impl Future<Output = Result<Option<Digest>, Refusal>> + Send;
    fn stamp(&self, position: u64) -> impl Future<Output = Result<TimedCut, Refusal>> + Send;
    fn describe(&self, table: &TableName, position: u64) -> impl Future<Output = Result<TableDef, Refusal>> + Send;
    /// Return one page under database scope at the requested history position.
    fn rows(&self, position: u64, population: Population<'_, Self::Cursor>)
        -> impl Future<Output = Result<(Vec<TypedRow>, Option<Self::Cursor>), Refusal>> + Send;
    fn changed_addresses(&self, _table: &TableName, _place: &[u8], _position: u64)
        -> Option<BTreeSet<Vec<u8>>> { None }
}

pub fn relation(table: &TableName, place: &[u8]) -> Relation {
    Relation { table: table.to_string(), place: place.to_vec() }
}

pub fn unit_id(unit: &[u8]) -> [u8; 32] { KeyId::of(unit).0 }

#[derive(Serialize, Deserialize)]
pub struct Record {
    pub key: RowKey,
    pub bytes: Vec<u8>,
}

pub fn decode_record(bytes: &[u8]) -> Result<(TableName, TypedRow), Refusal> {
    codec().deserialize(bytes).map_err(|_| Refusal::Corrupt)
}

pub fn decode(bytes: &[u8]) -> Result<TypedRow, Refusal> {
    decode_record(bytes).map(|(_, row)| row)
}

#[derive(Serialize, Deserialize)]
pub struct Baseline {
    pub records: Vec<Record>,
    pub schema: Vec<TableDef>,
}

#[derive(Serialize, Deserialize)]
pub enum Edit {
    Put { before: Option<Record>, after: Record },
    Remove(Record),
}

impl Edit {
    pub fn images(&self) -> (Option<&Record>, Option<&Record>) {
        match self {
            Self::Put { before, after } => (before.as_ref(), Some(after)),
            Self::Remove(row) => (Some(row), None),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Turn {
    pub position: u64,
    pub timestamp_us: u64,
    /// Complete replacement catalog at this position, when it changed.
    pub schema: Option<Vec<TableDef>>,
    pub edits: Vec<Edit>,
}

fn charge(remaining: &mut usize, amount: usize) -> Result<(), Refusal> {
    *remaining = step::left(*remaining, amount).ok_or(Refusal::TooLarge)?;
    Ok(())
}

fn encoded_size(value: &impl Serialize) -> Result<usize, Refusal> {
    codec().serialized_size(value).map(|bytes| bytes as usize).map_err(|_| Refusal::TooLarge)
}

/// Batch the codec's small writes without collecting the entire catalog or closure page.
fn hash_encoding(hash: &mut Sha256, value: &impl Serialize) -> Result<(), Refusal> {
    let mut buffer = std::io::BufWriter::with_capacity(1024, hash);
    codec().serialize_into(&mut buffer, value).map_err(|_| Refusal::TooLarge)?;
    std::io::Write::flush(&mut buffer).map_err(|_| Refusal::TooLarge)
}

fn name(relation: &Relation) -> Result<(&str, &str), Refusal> {
    let parts = relation.table.split_once('.').ok_or(Refusal::InvalidHistory)?;
    if !step::names_rows(relation.place.len(), parts.0 != rtdb_schema::model::OWN) { return Err(Refusal::InvalidHistory); }
    Ok(parts)
}

async fn catalog(
    db: &impl Capture, relations: &[Relation], at: u64, mut limit: usize,
) -> Result<Vec<TableDef>, Refusal> {
    let mut schema = BTreeMap::new();
    for relation in relations {
        let parts = name(relation)?;
        if let std::collections::btree_map::Entry::Vacant(slot) = schema.entry(parts) {
            let table = TableName::new(parts.0, parts.1).ok_or(Refusal::InvalidHistory)?;
            let def = description(db, &table, at, &mut limit).await?;
            slot.insert(def);
        }
    }
    Ok(schema.into_values().collect())
}

async fn description(
    db: &impl Capture, table: &TableName, at: u64, limit: &mut usize,
) -> Result<TableDef, Refusal> {
    let def = db.describe(table, at).await?;
    if !step::streams_edits(def.valid_mode == ValidMode::Instant, def.expires) { return Err(Refusal::InvalidHistory); }
    charge(limit, encoded_size(&def)?)?;
    Ok(def)
}

async fn tip(
    db: &impl Capture, relations: Vec<Relation>, position: u64, schema: &[TableDef], dependencies: BTreeSet<Digest>,
) -> Result<SourceTip, Refusal> {
    let cut = db.stamp(position).await?;
    let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
    let database = cut.basis.database_id();
    let incarnation = db.frontier().incarnation;
    let writer = db.frontier().writer;
    let mut hash = Sha256::new_with_prefix(b"rtdb/transition/basis/v4\0");
    hash.update(writer);
    let ancestry = db.ancestry(position).await?.ok_or(Refusal::OutsideArchive)?;
    hash.update(ancestry);
    hash_encoding(&mut hash, &(database, incarnation, relations.as_slice(), position, timestamp_us, schema))?;
    for unit in &dependencies { hash.update(unit); }
    Ok(SourceTip { writer, database, incarnation, ancestry, dependencies, relations, position, timestamp_us, digest: hash.finalize().into() })
}

/// Every page of both images uses the same place and id selection.
struct Selection<'a> {
    table: &'a TableName,
    place: &'a [u8],
    ids: Option<&'a BTreeSet<Vec<u8>>>,
}

impl Selection<'_> {
    fn hold(
        &self, row: &TypedRow, remaining: &mut usize, address: &mut Vec<u8>, bytes: &mut Vec<u8>,
    ) -> Result<RowKey, Refusal> {
        if !step::is_asked(row.key.prefix.as_slice() == self.place, self.ids.map(|ids| ids.contains(&row.key.suffix))) {
            return Err(Refusal::InvalidHistory);
        }
        let image = (self.table, row);
        let size = encoded_size(&image)?;
        charge(remaining, 64)?;
        charge(remaining, size)?;

        address.clear();
        codec().serialize_into(&mut *address, &(self.table, &row.key.prefix, &row.key.suffix, row.valid.from))
            .map_err(|_| Refusal::TooLarge)?;
        // The bounded sizing pass above already walked the row. Reuse an equal pair's buffer only
        // at its exact capacity so a smaller retained record never pins an oversized allocation.
        bytes.clear();
        if bytes.capacity() != size { *bytes = Vec::with_capacity(size); }
        image.serialize(&mut bincode::Serializer::new(&mut *bytes, codec())).map_err(|_| Refusal::TooLarge)?;
        if bytes.len() != size { return Err(Refusal::TooLarge); }
        Ok(Sha256::digest(address.as_slice()).into())
    }

    async fn selected(
        &self, db: &impl Capture, position: u64, remaining: &mut usize,
        mut accept: impl FnMut(RowKey, &mut Vec<u8>, &TypedRow) -> Result<(), Refusal> + Send,
    ) -> Result<(), Refusal> {
        let mut after = None;
        let mut address = Vec::new();
        let mut bytes = Vec::new();
        loop {
            let population = Population { table: self.table, place: self.place, ids: self.ids, after: after.as_ref() };
            let (page, resume) = db.rows(position, population).await?;
            if !step::page_advances(resume.is_some(), page.is_empty(), resume == after) { return Err(Refusal::InvalidHistory); }
            for row in page {
                let key = self.hold(&row, remaining, &mut address, &mut bytes)?;
                accept(key, &mut bytes, &row)?;
            }
            if resume.is_none() { return Ok(()); }
            after = resume;
        }
    }
}

/// After a guarded reconciliation a replacement population may advance,
/// never move to a different source or splice a sibling at the same cut.
/// The caller separately retains the set of units still owed.
pub fn continues(prior: &SourceTip, next: &SourceTip, minimum: u64) -> bool {
    prior.writer == next.writer && prior.database == next.database
        && prior.incarnation == next.incarnation && prior.relations == next.relations
        && step::follows(
            prior.position, prior.timestamp_us, next.position, next.timestamp_us, minimum, next.ancestry == prior.ancestry,
        )
}

/// The immutable projection of a predecessor used for denial lookup.
/// Its digest still commits to the complete selection. Only a signed
/// destination index may choose which dependency page to look up.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosureBasis(SourceTip, ClosureScope);

impl ClosureBasis {
    pub fn new(tip: &SourceTip) -> Self {
        Self(SourceTip {
            writer: tip.writer, database: tip.database, incarnation: tip.incarnation,
            position: tip.position, timestamp_us: tip.timestamp_us, ancestry: tip.ancestry,
            relations: tip.relations.clone(), digest: tip.digest, dependencies: BTreeSet::new(),
        }, ClosureScope::new(&tip.dependencies))
    }

    /// Only for ancestry admission. This projection has no dependency authority.
    pub fn predecessor(&self) -> &SourceTip { &self.0 }
    pub fn scope(&self) -> &ClosureScope { &self.1 }
    pub fn database(&self) -> [u8; 16] { self.0.database }
    pub fn incarnation(&self) -> Option<[u8; 16]> { self.0.incarnation }
    pub fn writer(&self) -> Digest { self.0.writer }
    pub fn position(&self) -> u64 { self.0.position }
    pub fn relations(&self) -> &[Relation] { &self.0.relations }
}

pub const CLOSURE_PAGE_UNITS: usize = 256;

/// Signed by the custodian together with the immutable manifest and ledger.
/// A local closure count permits a bounded independent proof of a stable prefix.
/// An observed page requires stable selection coverage across the whole pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureCursor {
    pub ordinal: u64,
    pub through: Digest,
    pub revision: Digest,
    pub lineage_count: Option<u64>,
    pub revisit: bool,
}

/// One bounded part of a custodian's immutable manifest. A terminal
/// empty page is valid only for the empty selection.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosurePage {
    pub basis: ClosureBasis,
    pub manifest: Digest,
    pub ordinal: u64,
    pub terminal: bool,
    pub dependencies: BTreeSet<Digest>,
}

impl ClosurePage {
    /// Shape and membership checks shared by both source adapters.
    /// The custodian independently authenticates the page.
    pub fn validate(&self) -> Result<(), Refusal> {
        if !paging::is_page(self.dependencies.len(), CLOSURE_PAGE_UNITS, self.terminal, self.ordinal) {
            return Err(Refusal::InvalidHistory);
        }
        let in_scope = self.dependencies.iter().all(|id| self.basis.scope().contains(id));
        if !paging::is_of_scope(!self.basis.0.dependencies.is_empty(), in_scope) { return Err(Refusal::InvalidHistory); }
        Ok(())
    }

    fn commitment(&self) -> Result<Digest, Refusal> {
        self.validate()?;
        let mut hash = Sha256::new_with_prefix(b"rtdb/closure-page/v2\0");
        hash_encoding(&mut hash, self)?;
        Ok(hash.finalize().into())
    }
}

/// A private retention request. A resumed observation targets the head by
/// default. A budget retry may explicitly ask for a smaller exact prefix.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    Baseline { relations: Vec<Relation>, dependencies: BTreeSet<Digest> },
    Resume { prior: SourceTip, through: Option<u64> },
    Reconcile { prior: SourceTip },
    ReconcilePage(ClosurePage),
    /// Lend the current writer without reading a relation or requiring a
    /// predecessor. Used to retire a publisher before its first poll.
    Standing,
}

pub type Advancement = Continuation<SourceTip, (SourceTip, Vec<Turn>)>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Observation {
    Baseline { tip: SourceTip, baseline: Baseline },
    Resumed(Advancement),
    Reconciled { position: u64, closed: BTreeSet<Digest> },
    ReconciledPage { request: Digest, revision: Digest, coverage: Digest, closed: BTreeSet<Digest> },
    Standing,
}

/// The current head and the requested view of history are sampled together.
/// In particular the end of a bounded prefix need not be the current head.
/// These are facts about one capture. A decoded capture alone grants no
/// continuing right to publish its contents.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Captured {
    pub head: TimedCut,
    pub observation: Observation,
}

/// The hosted wire image. The pool signature covers every byte, including
/// the erasure admission of a writer whose local cut did not advance.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedCapture {
    pub writer: Digest,
    pub incarnation: [u8; 16],
    pub closure_revision: Digest,
    pub capture: Captured,
}

impl HostedCapture {
    /// A signed cut and the paired image must describe the same birth.
    /// A replacement verdict can refer to an unrelated predecessor.
    pub fn check(&self, request: &Request) -> Result<(), Refusal> {
        self.capture.check(request)?;
        let prior = match (request, &self.capture.observation) {
            (Request::Standing, Observation::Standing) => return Ok(()),
            (Request::Baseline { .. }, Observation::Baseline { tip, .. }) => tip,
            (Request::Resume { .. }, Observation::Resumed(Continuation::Replaced)) => return Ok(()),
            (Request::Resume { prior, .. } | Request::Reconcile { prior }, _) => prior,
            (Request::ReconcilePage(page), Observation::ReconciledPage { revision, .. })
                if *revision == self.closure_revision => &page.basis.0,
            _ => return Err(Refusal::Corrupt),
        };
        if !paging::is_of_birth(prior.writer == self.writer, prior.incarnation == Some(self.incarnation)) {
            return Err(Refusal::SourceChanged);
        }
        Ok(())
    }
}

/// One non-renewable admission across all pages of a hosted publication.
/// Its caller separately excludes changes until the delivery completes.
#[derive(Default)]
pub struct Admission(std::sync::OnceLock<(TimedCut, Digest)>);

impl Admission {
    pub fn admit(&self, sample: &HostedCapture) -> Result<(), Refusal> {
        let version = (sample.capture.head, sample.closure_revision);
        if *self.0.get_or_init(|| version) != version { return Err(Refusal::SourceChanged); }
        Ok(())
    }
}

impl Captured {
    /// Check the authenticated answer against the request before handing
    /// it to a reducer. The caller separately verifies the pool signature
    /// and holds the authority to publish.
    pub fn check(&self, request: &Request) -> Result<(), Refusal> {
        let timestamp_us = u64::try_from(self.head.system_time.0).map_err(|_| Refusal::Corrupt)?;
        let head = CapturedHead {
            database: self.head.basis.database_id(), position: self.head.basis.position(), timestamp_us,
        };
        let matches = match (request, &self.observation) {
            (Request::Standing, Observation::Standing) => true,
            (Request::Baseline { relations, dependencies }, Observation::Baseline { tip, .. }) =>
                head.founds(relations, dependencies, tip),
            (Request::Resume { prior, through }, Observation::Resumed(plan)) =>
                head.resumes(prior, *through, plan),
            (Request::Reconcile { prior }, Observation::Reconciled { position, closed }) =>
                head.reconciles(prior, *position, closed),
            (Request::ReconcilePage(page), Observation::ReconciledPage { request, closed, .. }) =>
                head.answers_page(page, request, closed)?,
            _ => false,
        };
        if matches { Ok(()) } else { Err(Refusal::Corrupt) }
    }
}

/// The head that an answer was captured under.
struct CapturedHead {
    database: [u8; 16],
    position: u64,
    timestamp_us: u64,
}

impl CapturedHead {
    fn is(&self, tip: &SourceTip) -> bool {
        tip.database == self.database && step::is_at(tip.position, tip.timestamp_us, self.position, self.timestamp_us)
    }

    /// Whether `tip` is a baseline at the head over the relations and units that were asked for.
    fn founds(&self, relations: &[Relation], dependencies: &BTreeSet<Digest>, tip: &SourceTip) -> bool {
        if !self.is(tip) || relations.len() != tip.relations.len() { return false; }
        let same = if relations.is_sorted() {
            tip.relations.as_slice() == relations
        } else {
            let mut selected: Vec<_> = relations.iter().collect();
            selected.sort_unstable();
            tip.relations.iter().eq(selected)
        };
        same && dependencies.is_subset(&tip.dependencies)
    }

    /// A replaced predecessor may be of any history. Every other answer continues one that reaches the target, which is the head
    /// where the request names none.
    fn resumes(&self, prior: &SourceTip, through: Option<u64>, plan: &Advancement) -> bool {
        let target = through.unwrap_or(self.position);
        matches!(plan, Continuation::Replaced) || (step::may_resume(
            prior.database == self.database, prior.position, target, self.position, prior.timestamp_us, self.timestamp_us,
        ) && self.answers(prior, target, plan))
    }

    fn answers(&self, prior: &SourceTip, target: u64, plan: &Advancement) -> bool {
        match plan {
            Continuation::Replaced => true,
            Continuation::Current(tip) => target == self.position && tip == prior && self.is(tip),
            Continuation::Collected { floor } => step::is_collected(*floor, prior.position, self.position),
            Continuation::Invalidated { closed } => !closed.is_empty(),
            Continuation::BudgetExceeded { through } => step::is_short_of(*through, prior.position, target),
            Continuation::Changes((tip, turns)) => self.changes(prior, target, tip, turns),
        }
    }

    /// Whether `turns` lead from the predecessor to a tip at `target` that keeps its source and its units.
    fn changes(&self, prior: &SourceTip, target: u64, tip: &SourceTip, turns: &[Turn]) -> bool {
        tip.database == self.database
            && step::reaches(tip.position, tip.timestamp_us, target, self.position, self.timestamp_us)
            && leads(prior, tip, turns)
            && continues(prior, tip, target)
            && prior.dependencies.is_subset(&tip.dependencies)
    }

    /// Whether `closed` answers the very page that was asked for, from a basis that this head has reached.
    fn answers_page(&self, page: &ClosurePage, request: &Digest, closed: &BTreeSet<Digest>) -> Result<bool, Refusal> {
        Ok(paging::is_reached(page.basis.database() == self.database, page.basis.position(), self.position)
            && page.commitment()? == *request && closed.is_subset(&page.dependencies))
    }

    fn reconciles(&self, prior: &SourceTip, position: u64, closed: &BTreeSet<Digest>) -> bool {
        prior.database == self.database && prior.position <= self.position && position == self.position
            && closed.is_subset(&prior.dependencies)
    }
}

/// Whether each turn comes right after the one before it, from the predecessor to the tip.
fn leads(prior: &SourceTip, tip: &SourceTip, turns: &[Turn]) -> bool {
    let mut last = (prior.position, prior.timestamp_us);
    for turn in turns {
        if !step::is_next_turn(last.0, last.1, turn.position, turn.timestamp_us) { return false; }
        last = (turn.position, turn.timestamp_us);
    }
    !turns.is_empty() && last == (tip.position, tip.timestamp_us)
}

/// A trusted site may use the same release operation under either an
/// embedded answer guard or an authenticated hosted observation and host
/// publication fence. Acquire current authority before invoking the callback.
/// Keep the hold until synchronous copy-out or checkpoint publication
/// finishes. Never return a deferred release or re-enter the owner in it.
pub trait PublicationSource {
    fn with_capture<T>(
        &self, request: Request, publish: impl FnOnce(Captured) -> T,
    ) -> impl Future<Output = Result<T, Refusal>>;

    fn with_observation<T>(
        &self, request: Request, publish: impl FnOnce(Observation) -> T,
    ) -> impl Future<Output = Result<T, Refusal>> {
        self.with_capture(request, move |captured| publish(captured.observation))
    }
}

pub const MAX_WIRE_BYTES: usize = 2 << 20;

/// One bounded JSON response. A large string fragment can skip several growth steps.
struct WireBuffer(Vec<u8>);

impl std::io::Write for WireBuffer {
    fn write(&mut self, input: &[u8]) -> std::io::Result<usize> {
        let end = self.0.len().saturating_add(input.len());
        if !step::within(end, MAX_WIRE_BYTES) { return Err(std::io::ErrorKind::WriteZero.into()); }
        if end > self.0.capacity() {
            let capacity = end.max(64).next_power_of_two().min(MAX_WIRE_BYTES);
            self.0.reserve_exact(capacity - self.0.len());
        }
        self.0.extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

/// Stop serialization at the wire bound, including JSON byte expansion.
pub fn encode(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    let mut out = WireBuffer(Vec::new());
    serde_json::to_writer(&mut out, value).map_err(|_| Refusal::TooLarge)?;
    Ok(out.0)
}

pub fn from_wire<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Refusal> {
    if !step::within(bytes.len(), MAX_WIRE_BYTES) { return Err(Refusal::TooLarge); }
    serde_json::from_slice(bytes).map_err(|_| Refusal::Corrupt)
}

impl Request {
    pub async fn execute(self, db: &impl Capture, bytes: usize, turns: u64) -> Result<Observation, Refusal> {
        let bytes = bytes.min(MAX_BYTES);
        let frontier = db.frontier();
        if !is_span(frontier.floor, frontier.head) { return Err(Refusal::OutsideArchive); }
        match self {
            Self::Baseline { relations, dependencies } => {
                let (tip, baseline) = baseline_tracking(db, relations, dependencies, bytes).await?;
                Ok(Observation::Baseline { tip, baseline })
            }
            Self::Resume { prior, through } => {
                let result = resume(db, prior, through.unwrap_or(frontier.head), bytes, turns.min(4096)).await?;
                Ok(Observation::Resumed(result))
            }
            Self::Standing => Ok(Observation::Standing),
            Self::Reconcile { prior } => reconciled(db, frontier, &prior).await,
            Self::ReconcilePage(page) => reconciled_page(db, frontier, &page).await,
        }
    }
}

async fn reconciled_page(db: &impl Capture, frontier: Frontier, page: &ClosurePage) -> Result<Observation, Refusal> {
    let request = page.commitment()?;
    admit_closures(db, frontier, &page.basis.0).await?;
    let closed = db.closed(&page.dependencies)?;
    if !closed.is_subset(&page.dependencies) { return Err(Refusal::Corrupt); }
    Ok(Observation::ReconciledPage { request, revision: db.closure_revision(), coverage: db.closure_coverage(&page.basis), closed })
}

async fn admit_closures(db: &impl Capture, frontier: Frontier, prior: &SourceTip) -> Result<(), Refusal> {
    if !frontier.owns(prior) { return Err(Refusal::InvalidHistory); }
    let ancestry = if step::is_retained(true, prior.position, frontier.floor) {
        db.ancestry(prior.position).await?
    } else { None };
    frontier.admit_lineage(prior, |_| ancestry)
}

async fn reconciled(db: &impl Capture, frontier: Frontier, prior: &SourceTip) -> Result<Observation, Refusal> {
    admit_closures(db, frontier, prior).await?;
    let closed = db.closed(&prior.dependencies)?;
    if !closed.is_subset(&prior.dependencies) { return Err(Refusal::Corrupt); }
    Ok(Observation::Reconciled { position: frontier.head, closed })
}

/// Puts the relations of a request in order. It names each once, and no more units than a tip may depend on.
fn admit(relations: &mut [Relation], dependencies: &BTreeSet<Digest>) -> Result<(), Refusal> {
    if !step::within(dependencies.len(), MAX_UNITS) { return Err(Refusal::TooLarge); }
    relations.sort_unstable();
    if !names_relations(relations.len(), relations.is_sorted_by(|left, right| left != right)) { return Err(Refusal::InvalidHistory); }
    Ok(())
}

/// A subscriber can still hold units it saw in earlier cuts, even for
/// rows deleted before the replacement population was sampled.
pub async fn baseline_tracking(
    db: &impl Capture, mut relations: Vec<Relation>, dependencies: BTreeSet<Digest>, budget: usize,
) -> Result<(SourceTip, Baseline), Refusal> {
    admit(&mut relations, &dependencies)?;
    let position = db.frontier().head;
    let budget = budget.min(MAX_BYTES);
    let schema = catalog(db, &relations, position, budget).await?;
    let mut remaining = budget;
    charge(&mut remaining, encoded_size(&schema)?)?;
    let mut records: Vec<Record> = Vec::new();
    let mut observed = ObservedUnits::Held(dependencies);
    for group in selected_tables(&relations) {
        let SelectedTable { table, places } = group?;
        for relation in places {
            let selection = Selection { table: &table, place: &relation.place, ids: None };
            let mut rows = BTreeMap::new();
            selection.selected(db, position, &mut remaining, |key, bytes, row| {
                unique(&mut rows, key, std::mem::take(bytes))?;
                observed.observe(row, MAX_UNITS);
                Ok(())
            }).await?;
            records.extend(rows.into_iter().map(|(key, bytes)| Record { key, bytes }));
        }
    }
    let dependencies = observed.finish()?;
    if !db.closed(&dependencies)?.is_empty() { return Err(Refusal::InvalidHistory); }
    let tip = tip(db, relations, position, &schema, dependencies).await?;
    Ok((tip, Baseline { records, schema }))
}

fn unique<T>(rows: &mut BTreeMap<RowKey, T>, key: RowKey, image: T) -> Result<(), Refusal> {
    if rows.insert(key, image).is_some() { return Err(Refusal::InvalidHistory); }
    Ok(())
}

/// Keep the address after comparing the pair so a repeated after image still refuses the whole turn.
enum Image {
    Before(Vec<u8>),
    Seen,
}

/// Whether the after image entered the observation.
fn difference(rows: &mut BTreeMap<RowKey, Image>, edits: &mut Vec<Edit>, key: RowKey, after: &mut Vec<u8>) -> Result<bool, Refusal> {
    let before = match rows.insert(key, Image::Seen) {
        Some(Image::Seen) => return Err(Refusal::InvalidHistory),
        Some(Image::Before(bytes)) if bytes.as_slice() == after.as_slice() => return Ok(false),
        Some(Image::Before(bytes)) => Some(Record { key, bytes }),
        None => None,
    };
    let after = Record { key, bytes: std::mem::take(after) };
    edits.push(Edit::Put { before, after });
    Ok(true)
}

impl Selection<'_> {
    async fn append_edits(
        &self, db: &impl Capture, position: u64, remaining: &mut usize, edits: &mut Vec<Edit>, observed: &mut ObservedUnits,
    ) -> Result<(), Refusal> {
        let mut rows = BTreeMap::new();
        self.selected(db, position - 1, remaining, |key, bytes, _| {
            unique(&mut rows, key, Image::Before(std::mem::take(bytes)))
        }).await?;
        let start = edits.len();
        self.selected(db, position, remaining, |key, bytes, row| {
            if difference(&mut rows, edits, key, bytes)? { observed.observe(row, MAX_UNITS); }
            Ok(())
        }).await?;

        // A relation emits puts by address followed by removals by address, regardless of page order.
        edits.split_at_mut(start).1.sort_unstable_by_key(|edit| match edit {
            Edit::Put { after, .. } => after.key,
            Edit::Remove(row) => row.key,
        });
        edits.extend(rows.into_iter().filter_map(|(key, image)| match image {
            Image::Before(bytes) => Some(Edit::Remove(Record { key, bytes })),
            Image::Seen => None,
        }));
        Ok(())
    }
}

/// Collect the units of the exact typed rows just encoded, without opening their columns again.
/// A full inventory cannot shrink. Defer its refusal until all the rows and the catalog have been charged.
enum ObservedUnits {
    Held(BTreeSet<Digest>),
    Overflow,
}

impl ObservedUnits {
    fn observe(&mut self, row: &TypedRow, limit: usize) {
        let Self::Held(held) = self else { return };
        for unit in &row.units {
            held.insert(unit_id(unit));
            if !step::within(held.len(), limit) {
                *self = Self::Overflow;
                return;
            }
        }
    }

    fn finish(self) -> Result<BTreeSet<Digest>, Refusal> {
        match self {
            Self::Held(held) => Ok(held),
            Self::Overflow => Err(Refusal::TooLarge),
        }
    }
}

/// The ancestry of the predecessor, where the frontier still has it.
async fn standing(db: &impl Capture, frontier: &Frontier, prior: &SourceTip) -> Result<Option<Digest>, Refusal> {
    if !step::is_retained(frontier.owns(prior), prior.position, frontier.floor) { return Ok(None); }
    db.ancestry(prior.position).await?.ok_or(Refusal::OutsideArchive).map(Some)
}

/// The catalog of a predecessor that still stands, with those of its units that were closed. Its tip is made again from the
/// history and has to be the one that was handed in.
async fn opened(
    db: &impl Capture, prior: SourceTip, ancestry: Option<Digest>, budget: usize,
) -> Result<(SourceTip, Option<Vec<TableDef>>, BTreeSet<Digest>), Refusal> {
    if !names_relations(prior.relations.len(), ancestry == Some(prior.ancestry)) {
        return Ok((prior, None, BTreeSet::new()));
    }
    let schema = catalog(db, &prior.relations, prior.position, budget).await?;
    // Both collections are hashed and returned intact. Compare every other field of the rebuilt tip.
    let SourceTip { writer, database, incarnation, ancestry, dependencies, relations, position, timestamp_us, digest } = prior;
    let rebuilt = tip(db, relations, position, &schema, dependencies).await?;
    if (writer, database, incarnation, ancestry, position, timestamp_us, digest)
        != (rebuilt.writer, rebuilt.database, rebuilt.incarnation, rebuilt.ancestry, rebuilt.position, rebuilt.timestamp_us, rebuilt.digest)
    {
        return Err(Refusal::InvalidHistory);
    }
    let closed = db.closed(&rebuilt.dependencies)?;
    Ok((rebuilt, Some(schema), closed))
}

/// Carry the predecessor's private selection and unit inventory through admission and into the next tip.
pub async fn resume(
    db: &impl Capture, prior: SourceTip, through: u64, budget: usize, turns: u64,
) -> Result<Advancement, Refusal> {
    let frontier = db.frontier();
    let budget = budget.min(MAX_BYTES);
    let ancestry = standing(db, &frontier, &prior).await?;
    let (prior, opened, closed) = opened(db, prior, ancestry, budget).await?;
    let plan = frontier.plan(&prior, through, turns.min(4096), |_| ancestry,
        || opened.ok_or(Refusal::InvalidHistory), || closed)?;
    match plan {
        Continuation::Current(_) => Ok(Continuation::Current(prior)),
        Continuation::Changes(schema) => replay(db, prior, schema, through, budget).await,
        Continuation::Invalidated { closed } => Ok(Continuation::Invalidated { closed }),
        Continuation::Collected { floor } => Ok(Continuation::Collected { floor }),
        Continuation::Replaced => Ok(Continuation::Replaced),
        Continuation::BudgetExceeded { through } => Ok(Continuation::BudgetExceeded { through }),
    }
}

/// A replacement catalog belongs to the turn that introduced it. Its ordinal survives vector growth.
enum TurnCatalog {
    Opened(Vec<TableDef>),
    Replacement(usize),
}

impl TurnCatalog {
    fn current<'a>(&'a self, turns: &'a [Turn]) -> Result<&'a [TableDef], Refusal> {
        match self {
            Self::Opened(schema) => Ok(schema),
            Self::Replacement(slot) => turns.get(*slot).and_then(|turn| turn.schema.as_deref()).ok_or(Refusal::InvalidHistory),
        }
    }
}

/// Reads each turn after the predecessor up to `through`, as far as the budget goes.
async fn replay(
    db: &impl Capture, prior: SourceTip, schema: Vec<TableDef>, through: u64, budget: usize,
) -> Result<Advancement, Refusal> {
    let SourceTip { relations, dependencies, position: start, .. } = prior;
    let tables = selected_tables(&relations).collect::<Result<Vec<_>, _>>()?;
    let mut replay = Replay { db, tables, next: Vec::new(), budget, remaining: budget, observed: ObservedUnits::Held(dependencies) };
    let mut catalog = TurnCatalog::Opened(schema);
    let mut turns = Vec::new();
    for position in start + 1..=through {
        let Some(turn) = replay.turn(position, catalog.current(&turns)?).await? else {
            return Ok(Continuation::BudgetExceeded { through: position - 1 });
        };
        if turn.schema.is_some() { catalog = TurnCatalog::Replacement(turns.len()); }
        turns.push(turn);
    }
    let Replay { observed, tables, next, .. } = replay;
    drop((tables, next));
    let dependencies = observed.finish()?;
    let closed = db.closed(&dependencies)?;
    if !closed.is_empty() { return Ok(Continuation::Invalidated { closed }); }
    let tip = tip(db, relations, through, catalog.current(&turns)?, dependencies).await?;
    Ok(Continuation::Changes((tip, turns)))
}

/// What was read, or None where it did not fit in the budget.
fn within_budget<T>(read: Result<T, Refusal>) -> Result<Option<T>, Refusal> {
    match read {
        Err(Refusal::TooLarge) => Ok(None),
        read => read.map(Some),
    }
}

/// The catalog checked each place and admission established strict relation order.
/// The separator sorts before every declared identifier byte, so this is also TableName order.
struct SelectedTable<'a> {
    table: TableName,
    places: &'a [Relation],
}

fn selected_tables(relations: &[Relation]) -> impl Iterator<Item = Result<SelectedTable<'_>, Refusal>> {
    relations.chunk_by(|a, b| a.table == b.table).map(|places| {
        let (schema, name) = name(places.first().ok_or(Refusal::InvalidHistory)?)?;
        let table = TableName::new(schema, name).ok_or(Refusal::InvalidHistory)?;
        Ok(SelectedTable { table, places })
    })
}

/// The state that the turns after a predecessor are read under.
struct Replay<'a, C> {
    db: &'a C,
    tables: Vec<SelectedTable<'a>>,
    next: Vec<TableDef>,
    budget: usize,
    remaining: usize,
    observed: ObservedUnits,
}

impl<C: Capture> Replay<'_, C> {
    async fn replacement(&mut self, position: u64, previous: &[TableDef]) -> Result<Option<Vec<TableDef>>, Refusal> {
        let mut limit = self.budget;
        let mut next = std::mem::take(&mut self.next);
        next.reserve_exact(self.tables.len());
        for selected in &self.tables {
            next.push(description(self.db, &selected.table, position, &mut limit).await?);
        }
        if next.as_slice() == previous {
            next.clear();
            self.next = next;
            return Ok(None);
        }
        Ok(Some(next))
    }

    /// The turn at `position`, or None where it does not fit in the budget.
    async fn turn(&mut self, position: u64, previous: &[TableDef]) -> Result<Option<Turn>, Refusal> {
        let cut = self.db.stamp(position).await?;
        let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
        let Some(schema) = within_budget(self.replacement(position, previous).await)? else { return Ok(None) };
        let Some(edits) = within_budget(self.edits(position).await)? else { return Ok(None) };
        if let Some(replacement) = &schema {
            let size = encoded_size(replacement)?;
            if charge(&mut self.remaining, size).is_err() { return Ok(None); }
        }
        if matches!(self.observed, ObservedUnits::Overflow) { return Err(Refusal::TooLarge); }
        Ok(Some(Turn { position, timestamp_us, schema, edits }))
    }

    async fn edits(&mut self, position: u64) -> Result<Vec<Edit>, Refusal> {
        let mut edits = Vec::new();
        for SelectedTable { table, places } in &self.tables {
            for relation in *places {
                let ids = self.db.changed_addresses(table, &relation.place, position);
                if ids.as_ref().is_some_and(BTreeSet::is_empty) { continue; }
                let ids = ids.as_ref().filter(|ids| step::within(ids.len(), MAX_NAMED_IDS));
                let selection = Selection { table, place: &relation.place, ids };
                selection.append_edits(self.db, position, &mut self.remaining, &mut edits, &mut self.observed).await?;
            }
        }
        Ok(edits)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_capacity_tracks_json_bytes_and_stops_at_the_last_escaped_byte() {
        use std::io::Write;
        let small = encode(&Request::Standing).unwrap();
        assert_eq!(small, serde_json::to_vec(&Request::Standing).unwrap());
        assert!(small.capacity() <= 64);
        let mut text = "é".repeat((MAX_WIRE_BYTES - 8) / 2);
        text.push('\0');
        let exact = encode(&text).unwrap();
        assert_eq!(exact.len(), MAX_WIRE_BYTES);
        assert_eq!(exact.capacity(), MAX_WIRE_BYTES);
        assert_eq!(exact, serde_json::to_vec(&text).unwrap());
        assert_eq!(from_wire::<String>(&exact).unwrap(), text);
        text.push('x');
        assert_eq!(encode(&text), Err(Refusal::TooLarge));
        let mut out = WireBuffer(Vec::new());
        out.write_all(&exact[..MAX_WIRE_BYTES - 1]).unwrap();
        assert_eq!(out.write_all(b"xy").unwrap_err().kind(), std::io::ErrorKind::WriteZero);
        assert_eq!(out.0.len(), MAX_WIRE_BYTES - 1);
        out.write_all(b"x").unwrap();
        assert_eq!(out.0.capacity(), MAX_WIRE_BYTES);
    }

    #[test]
    fn a_prefix_keeps_its_admitting_head_and_cannot_skip_a_quiet_turn() {
        use rtdb_storage_encoding::coord::Cut;
        use rtdb_value::timestamp::Timestamp;
        let database = [7; 16];
        let prior = SourceTip {
            writer: [1; 32], database, incarnation: Some([2; 16]), ancestry: [3; 32],
            dependencies: BTreeSet::new(), relations: vec![Relation {
                table: "app.orders".to_owned(), place: vec![5],
            }], position: 10, timestamp_us: 90, digest: [4; 32],
        };
        let request = Request::Resume { prior: prior.clone(), through: Some(12) };
        let mut tip = SourceTip { position: 12, timestamp_us: 95, ancestry: [8; 32], ..prior.clone() };
        assert!(continues(&prior, &tip, 11));
        assert!(!continues(&prior, &tip, 13));
        tip.incarnation = Some([9; 16]);
        assert!(!continues(&prior, &tip, 10));
        tip.incarnation = prior.incarnation;
        let turn = |position| Turn { position, timestamp_us: 95, schema: None, edits: vec![] };
        let sample = |turns| Captured {
            head: TimedCut { basis: Cut::new(database, 16), system_time: Timestamp(100) },
            observation: Observation::Resumed(Continuation::Changes((tip.clone(), turns))),
        };
        let encoded = encode(&sample(vec![turn(11), turn(12)])).unwrap();
        let recovered = from_wire::<Captured>(&encoded).unwrap();
        recovered.check(&request).unwrap();
        assert_eq!(recovered.head.basis.position(), 16);
        let admission = Admission::default();
        let held = HostedCapture { writer: [1; 32], incarnation: [2; 16], closure_revision: [7; 32], capture: sample(vec![turn(11), turn(12)]) };
        let mut held = from_wire::<HostedCapture>(&encode(&held).unwrap()).unwrap();
        held.check(&request).unwrap();
        held.incarnation = [9; 16];
        assert_eq!(held.check(&request), Err(Refusal::SourceChanged));
        held.incarnation = [2; 16];
        admission.admit(&held).unwrap();
        admission.admit(&held).unwrap();
        held.closure_revision = [8; 32];
        assert_eq!(admission.admit(&held), Err(Refusal::SourceChanged));
        assert_eq!(sample(vec![turn(12)]).check(&request), Err(Refusal::Corrupt));
        assert_eq!(recovered.check(&Request::Resume { prior, through: None }), Err(Refusal::Corrupt));
    }

    #[test]
    fn closure_pages_bind_the_exact_request_and_admitted_revision() {
        use rtdb_storage_encoding::coord::Cut;
        use rtdb_value::timestamp::Timestamp;
        let database = [7; 16];
        let tip = SourceTip {
            writer: [1; 32], database, incarnation: Some([2; 16]), ancestry: [3; 32],
            dependencies: BTreeSet::from([[5; 32]]), relations: vec![Relation { table: "app.orders".into(), place: vec![5] }],
            position: 10, timestamp_us: 90, digest: [4; 32],
        };
        let mut page = ClosurePage {
            basis: ClosureBasis::new(&tip), manifest: [8; 32], ordinal: 7, terminal: true,
            dependencies: BTreeSet::from([[5; 32]]),
        };
        let mut answer = HostedCapture {
            writer: tip.writer, incarnation: [2; 16], closure_revision: [9; 32],
            capture: Captured {
                head: TimedCut { basis: Cut::new(database, 16), system_time: Timestamp(100) },
                observation: Observation::ReconciledPage {
                    request: page.commitment().unwrap(), revision: [9; 32], coverage: [3; 32], closed: page.dependencies.clone(),
                },
            },
        };
        let request = Request::ReconcilePage(page.clone());
        answer.check(&request).unwrap();
        assert_eq!(answer.check(&Request::Standing), Err(Refusal::Corrupt));
        let standing = Captured { head: answer.capture.head, observation: Observation::Standing };
        assert_eq!(standing.check(&request), Err(Refusal::Corrupt));
        standing.check(&Request::Standing).unwrap();
        page.ordinal += 1;
        assert!(answer.check(&Request::ReconcilePage(page.clone())).is_err());
        answer.closure_revision = [6; 32];
        assert!(answer.check(&request).is_err());
        page.dependencies = BTreeSet::from([[6; 32]]);
        assert!(page.validate().is_err());
        page.dependencies = BTreeSet::from([[5; 32]]);
        page.terminal = false;
        assert!(page.commitment().is_err());
        page.dependencies = (0..=CLOSURE_PAGE_UNITS).map(|i| unit_id(&i.to_be_bytes())).collect();
        assert!(page.commitment().is_err());
    }

    #[derive(Default)]
    struct Pages {
        head: u64,
        rows: BTreeMap<u64, Vec<TypedRow>>,
        closed: BTreeSet<Digest>,
        additions: BTreeMap<u64, String>,
        selections: std::sync::Mutex<Vec<Relation>>,
    }

    impl Capture for Pages {
        type Cursor = usize;

        fn frontier(&self) -> Frontier {
            Frontier { database: [7; 16], writer: [1; 32], incarnation: Some([2; 16]), head: self.head, floor: 0 }
        }

        fn closure_revision(&self) -> Digest { [6; 32] }

        fn closed(&self, dependencies: &BTreeSet<Digest>) -> Result<BTreeSet<Digest>, Refusal> {
            Ok(self.closed.intersection(dependencies).copied().collect())
        }

        async fn ancestry(&self, position: u64) -> Result<Option<Digest>, Refusal> {
            Ok(Some([position as u8; 32]))
        }

        async fn stamp(&self, position: u64) -> Result<TimedCut, Refusal> {
            use rtdb_storage_encoding::coord::Cut;
            use rtdb_value::timestamp::Timestamp;
            Ok(TimedCut { basis: Cut::new(self.frontier().database, position), system_time: Timestamp(position as i64) })
        }

        async fn describe(&self, table: &TableName, position: u64) -> Result<TableDef, Refusal> {
            use rtdb_schema::model::{ColumnDef, ColumnType};
            let columns = self.additions.range(..=position).map(|(_, name)| ColumnDef {
                name: name.clone(), ty: ColumnType::Int64, nullable: true, backfill: None,
            }).collect();
            Ok(TableDef {
                table: table.clone(), primary_key: vec!["_id".into()], columns, indexes: vec![],
                valid_mode: ValidMode::Period, expires: false, partition_by: None,
            })
        }

        async fn rows(&self, position: u64, population: Population<'_, usize>) -> Result<(Vec<TypedRow>, Option<usize>), Refusal> {
            let rows = self.rows.get(&position).map_or(&[][..], Vec::as_slice);
            let start = population.after.copied().unwrap_or_default();
            let page = rows.get(start).cloned().into_iter().collect();
            Ok((page, (start + 1 < rows.len()).then_some(start + 1)))
        }

        fn changed_addresses(&self, table: &TableName, place: &[u8], _: u64) -> Option<BTreeSet<Vec<u8>>> {
            self.selections.lock().unwrap().push(relation(table, place));
            None
        }
    }

    fn ready<T>(future: impl Future<Output = T> + Send) -> T {
        use std::task::{Context, Poll, Waker};
        let mut future = std::pin::pin!(future);
        let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(Waker::noop())) else { panic!() };
        value
    }

    fn row(id: u8, from: i64, to: Option<i64>) -> TypedRow {
        use rtdb_schema::model::{PrimaryKey, ValidTime};
        TypedRow {
            key: PrimaryKey { prefix: vec![5], suffix: vec![id] }, valid: ValidTime { from, to },
            units: [vec![id]].into(), expires: None, columns: BTreeMap::new(),
        }
    }

    #[test]
    fn transitions_preserve_both_sides_without_repeating_unchanged_values() {
        let table = TableName::new("app", "orders").unwrap();
        let selection = Selection { table: &table, place: &[5], ids: None };
        let old = row(1, -8, Some(0));
        let updated = row(1, -8, Some(-2));
        let mut same = row(1, 0, None);
        same.units = [vec![11]].into();
        let deleted = [row(3, 0, None), row(2, 0, None)];
        let added = [row(6, i64::MIN, None), row(4, 0, None)];
        let db = Pages {
            rows: [
                (7, vec![deleted[0].clone(), same.clone(), old.clone(), deleted[1].clone()]),
                (8, vec![updated.clone(), added[1].clone(), same, added[0].clone()]),
            ].into(),
            ..Pages::default()
        };
        let mut remaining = db.rows.values().flatten().map(|r| 64 + codec().serialize(&(&table, r)).unwrap().len()).sum();
        let mut edits = vec![Edit::Remove(Record { key: [255; 32], bytes: vec![] })];
        let mut observed = ObservedUnits::Held([[9; 32]].into());
        ready(selection.append_edits(&db, 8, &mut remaining, &mut edits, &mut observed)).unwrap();
        assert_eq!(observed.finish().unwrap(), BTreeSet::from([[9; 32], unit_id(&[1]), unit_id(&[4]), unit_id(&[6])]));
        assert_eq!(remaining, 0);
        let [Edit::Remove(prefix), puts @ .., Edit::Remove(first), Edit::Remove(last)] = edits.as_slice() else { panic!() };
        assert_eq!(prefix.key, [255; 32]);
        let mut removed = [decode(&first.bytes).unwrap(), decode(&last.bytes).unwrap()];
        assert!(first.key < last.key);
        removed.sort_by_key(|r| r.key.clone());
        assert_eq!(removed, [deleted[1].clone(), deleted[0].clone()]);
        let mut inserted = Vec::new();
        let mut changed = Vec::new();
        let mut keys = Vec::new();
        for edit in puts {
            let Edit::Put { before, after } = edit else { panic!() };
            keys.push(after.key);
            match before {
                Some(before) => {
                    assert_eq!(before.key, after.key);
                    changed.push((decode(&before.bytes).unwrap(), decode(&after.bytes).unwrap()));
                }
                None => inserted.push(decode(&after.bytes).unwrap()),
            }
        }
        assert!(keys.is_sorted_by(|left, right| left < right));
        assert_eq!(changed, [(old, updated)]);
        inserted.sort_by_key(|r| r.key.clone());
        assert_eq!(inserted, [added[1].clone(), added[0].clone()]);
    }

    #[test]
    fn equal_images_drop_the_payload_but_still_charge_and_refuse_repeated_addresses() {
        let table = TableName::new("app", "orders").unwrap();
        let ids = [vec![1]].into();
        let selection = Selection { table: &table, place: &[5], ids: Some(&ids) };
        let same = row(1, 0, None);
        let size = 64 + codec().serialize(&(&table, &same)).unwrap().len();
        let mut budget = size;
        let mut bytes = Vec::new();
        let key = selection.hold(&same, &mut budget, &mut Vec::new(), &mut bytes).unwrap();
        let mut images = BTreeMap::from([(key, Image::Before(bytes.clone()))]);
        let mut equal = Vec::new();
        assert!(!difference(&mut images, &mut equal, key, &mut bytes).unwrap());
        assert!(equal.is_empty());
        assert_eq!(bytes.len() + 64, size);
        assert!(matches!(images.first_key_value(), Some((_, Image::Seen))));
        let run = |before, after, mut remaining| {
            let db = Pages { rows: [(0, before), (1, after)].into(), ..Pages::default() };
            let mut edits = Vec::new();
            let mut observed = ObservedUnits::Held(BTreeSet::new());
            ready(selection.append_edits(&db, 1, &mut remaining, &mut edits, &mut observed)).map(|()| (edits.len(), remaining))
        };
        let one = vec![same.clone()];
        let repeated = vec![same.clone(), same.clone()];
        assert_eq!(run(one.clone(), one.clone(), size * 2), Ok((0, 0)));
        assert_eq!(run(one.clone(), one.clone(), size * 2 - 1), Err(Refusal::TooLarge));
        assert_eq!(run(one.clone(), repeated.clone(), size * 3 - 1), Err(Refusal::TooLarge));
        assert_eq!(run(one.clone(), repeated.clone(), size * 3), Err(Refusal::InvalidHistory));
        assert_eq!(run(vec![], repeated.clone(), size * 2), Err(Refusal::InvalidHistory));
        assert_eq!(run(repeated, one.clone(), size * 3), Err(Refusal::InvalidHistory));
        assert_eq!(run(one.clone(), vec![row(2, 0, None)], size * 2), Err(Refusal::InvalidHistory));
        let mut other = same;
        other.key.prefix = vec![6];
        assert_eq!(run(one, vec![other], size * 2), Err(Refusal::InvalidHistory));
    }

    #[test]
    fn row_encoding_funds_the_exact_image_before_allocation_and_reuses_equal_widths() {
        let table = TableName::new("app", "orders").unwrap();
        let selection = Selection { table: &table, place: &[5], ids: None };
        let mut address = Vec::new();
        let mut bytes = Vec::new();
        let mut large = row(9, i64::MIN, Some(0));
        large.key.suffix = vec![7; 1024];
        large.units.insert(vec![42; 1024]);
        let mut denied = encoded_size(&(&table, &large)).unwrap() + 63;
        assert_eq!(selection.hold(&large, &mut denied, &mut address, &mut bytes), Err(Refusal::TooLarge));
        assert_eq!((address.capacity(), bytes.capacity()), (0, 0));
        let mut previous = None;
        for value in [large, row(1, -8, None), row(2, i64::MAX, None), row(2, -8, Some(42))] {
            let expected = codec().serialize(&(&table, &value)).unwrap();
            let encoded = codec().serialize(&(&table, &value.key.prefix, &value.key.suffix, value.valid.from)).unwrap();
            let mut budget = 64 + expected.len();
            let key = selection.hold(&value, &mut budget, &mut address, &mut bytes).unwrap();
            assert_eq!(budget, 0);
            assert_eq!(address, encoded);
            let expected_key: RowKey = Sha256::digest(&encoded).into();
            assert_eq!(key, expected_key);
            assert_eq!(bytes, expected);
            assert_eq!(bytes.capacity(), expected.len());
            if let Some((addr, payload, len)) = previous {
                assert_eq!(address.as_ptr(), addr);
                if len == bytes.len() { assert_eq!(bytes.as_ptr(), payload); }
            }
            previous = Some((address.as_ptr(), bytes.as_ptr(), bytes.len()));
        }
    }

    #[test]
    fn baseline_orders_pages_and_refuses_a_late_duplicate_or_closed_unit() {
        let table = TableName::new("app", "orders").unwrap();
        let mut db = Pages {
            rows: [(0, vec![row(2, 1, None), row(1, 2, None), row(2, -1, Some(1))])].into(),
            ..Pages::default()
        };
        let read = |db: &Pages| ready(baseline_tracking(db, vec![relation(&table, &[5])], BTreeSet::new(), MAX_BYTES));
        let (tip, baseline) = read(&db).unwrap();
        assert_eq!(baseline.records.len(), 3);
        assert!(baseline.records.is_sorted_by(|left, right| left.key < right.key));
        assert_eq!(tip.dependencies, BTreeSet::from([unit_id(&[1]), unit_id(&[2])]));
        db.closed.insert(unit_id(&[2]));
        assert!(matches!(read(&db), Err(Refusal::InvalidHistory)));
        db.closed.clear();
        db.rows.get_mut(&0).unwrap().push(row(2, 1, Some(5)));
        assert!(matches!(read(&db), Err(Refusal::InvalidHistory)));
    }

    #[test]
    fn replay_keeps_units_of_removed_rows_and_checks_new_units_before_release() {
        use rtdb_schema::model::Value;
        let table = TableName::new("app", "orders").unwrap();
        let mut changed = row(1, -8, None);
        changed.units = [vec![8], vec![9]].into();
        changed.columns.insert("payload".into(), Value::Binary(vec![42; 64 << 10]));
        let mut db = Pages {
            head: 3,
            rows: [
                (3, vec![row(1, -8, None), row(2, 0, None), row(3, 0, None)]),
                (4, vec![row(2, 0, None), changed, row(4, 0, None)]),
            ].into(),
            ..Pages::default()
        };
        let (prior, baseline) = ready(baseline_tracking(&db, vec![relation(&table, &[5])], [[7; 32]].into(), MAX_BYTES)).unwrap();
        let mut expected = BTreeSet::from([[7; 32]]);
        for record in baseline.records { expected.extend(decode(&record.bytes).unwrap().units.iter().map(|u| unit_id(u))); }
        assert_eq!(prior.dependencies, expected);
        db.head = 4;
        let Continuation::Changes((next, turns)) = ready(resume(&db, prior.clone(), 4, MAX_BYTES, 1)).unwrap() else { panic!() };
        assert_eq!(turns.len(), 1);
        for after in turns[0].edits.iter().filter_map(|edit| edit.images().1) {
            expected.extend(decode(&after.bytes).unwrap().units.iter().map(|unit| unit_id(unit)));
        }
        assert!(expected.contains(&unit_id(&[3])));
        assert!(expected.contains(&unit_id(&[9])));
        assert_eq!(next.dependencies, expected);
        db.closed.insert(unit_id(&[9]));
        assert!(matches!(ready(resume(&db, prior, 4, MAX_BYTES, 1)),
            Ok(Continuation::Invalidated { closed }) if closed == BTreeSet::from([unit_id(&[9])])));
    }

    #[test]
    fn inventory_overflow_waits_for_page_validation_and_budget_admission() {
        let table = TableName::new("app", "orders").unwrap();
        let relations = [relation(&table, &[5])];
        let mut db = Pages { head: 1, rows: [(1, vec![row(3, 0, None)])].into(), ..Pages::default() };
        let schema = ready(catalog(&db, &relations, 0, MAX_BYTES)).unwrap();
        let read = |db: &Pages, remaining| {
            let mut observed = ObservedUnits::Held([unit_id(&[1])].into());
            observed.observe(&row(1, 0, None), 1);
            assert!(matches!(observed, ObservedUnits::Held(_)));
            observed.observe(&row(2, 0, None), 1);
            assert!(matches!(observed, ObservedUnits::Overflow));
            let tables = selected_tables(&relations).collect::<Result<Vec<_>, _>>().unwrap();
            let mut replay = Replay { db, tables, next: Vec::new(), budget: MAX_BYTES, remaining, observed };
            ready(replay.turn(1, &schema)).map(|turn| turn.is_some())
        };
        assert_eq!(read(&db, MAX_BYTES), Err(Refusal::TooLarge));
        assert_eq!(read(&db, 0), Ok(false));
        db.rows.get_mut(&1).unwrap().push(row(3, 0, None));
        assert_eq!(read(&db, MAX_BYTES), Err(Refusal::InvalidHistory));
    }

    #[test]
    fn baseline_checks_every_place_and_compares_the_requested_multiset_in_table_order() {
        let db = Pages { head: 5, ..Pages::default() };
        let table = TableName::new("app", "orders").unwrap();
        let other = TableName::new("app0", "customers").unwrap();
        let mut asked = vec![relation(&other, &[1]), relation(&table, &[2]), relation(&table, &[1])];
        let units = BTreeSet::from([[4; 32]]);
        let (tip, baseline) = ready(baseline_tracking(&db, asked.clone(), units.clone(), MAX_BYTES)).unwrap();
        assert_eq!(baseline.schema.len(), 2);
        assert_eq!(baseline.schema[0].table, table);
        assert_eq!(baseline.schema[1].table, other);
        let head = CapturedHead { database: tip.database, position: 5, timestamp_us: 5 };
        for _ in 0..asked.len() {
            assert!(head.founds(&asked, &units, &tip));
            asked.rotate_left(1);
        }
        assert!(head.founds(&tip.relations, &units, &tip));
        assert!(!head.founds(&asked, &BTreeSet::from([[5; 32]]), &tip));
        assert!(!head.founds(&asked[..2], &units, &tip));
        let duplicate = vec![relation(&other, &[1]), relation(&table, &[1]), relation(&table, &[1])];
        assert!(!head.founds(&duplicate, &units, &tip));
        assert!(matches!(ready(baseline_tracking(&db, duplicate, units, MAX_BYTES)), Err(Refusal::InvalidHistory)));
        let empty_second = [relation(&table, &[5]), relation(&table, &[])];
        assert_eq!(ready(catalog(&db, &empty_second, 5, MAX_BYTES)), Err(Refusal::InvalidHistory));
        assert_eq!(ready(catalog(&db, &empty_second, 5, 0)), Err(Refusal::TooLarge));
        for invalid in ["rtdb.bounds", "public.orders", "app.", ".orders", "app", "app.ord.ers", "App.orders"] {
            let bad = Relation { table: invalid.to_owned(), place: vec![5] };
            assert_eq!(ready(catalog(&db, &[bad], 5, MAX_BYTES)), Err(Refusal::InvalidHistory));
        }
    }

    #[test]
    fn commitments_match_the_exact_catalog_and_closure_bytes_across_buffers() {
        let db = Pages { head: 17, ..Pages::default() };
        let table = TableName::new("app", "orders").unwrap();
        let relations = (1..=16u8).map(|id| relation(&table, &[id; 1024])).collect();
        let dependencies = (0..=u8::MAX).map(|id| [id; 32]).collect();
        let (tip, baseline) = ready(baseline_tracking(&db, relations, dependencies, MAX_BYTES)).unwrap();
        let bytes = codec().serialize(&(
            tip.database, tip.incarnation, tip.relations.as_slice(), tip.position,
            tip.timestamp_us, baseline.schema.as_slice(),
        )).unwrap();
        let mut hash = Sha256::new_with_prefix(b"rtdb/transition/basis/v4\0");
        hash.update(tip.writer);
        hash.update(tip.ancestry);
        hash.update(bytes);
        for unit in &tip.dependencies { hash.update(unit); }
        let expected: Digest = hash.finalize().into();
        assert_eq!(tip.digest, expected);

        let page = ClosurePage {
            basis: ClosureBasis::new(&tip), manifest: [9; 32], ordinal: 0, terminal: true,
            dependencies: tip.dependencies,
        };
        let bytes = codec().serialize(&page).unwrap();
        let expected: Digest = Sha256::new_with_prefix(b"rtdb/closure-page/v2\0").chain_update(bytes).finalize().into();
        assert_eq!(page.commitment(), Ok(expected));
    }

    #[test]
    fn the_owned_selection_and_inventory_survive_a_heartbeat_and_quiet_replay() {
        let mut db = Pages { head: 5, ..Pages::default() };
        let table = TableName::new("app", "orders").unwrap();
        let relations = vec![relation(&table, &[5])];
        let dependencies = (0..4096u32).map(|id| unit_id(&id.to_be_bytes())).collect::<BTreeSet<_>>();
        let selected = relations.as_ptr();
        let oldest = std::ptr::from_ref(dependencies.first().unwrap());
        let (prior, _) = ready(baseline_tracking(&db, relations, dependencies, MAX_BYTES)).unwrap();
        let expected = prior.clone();
        let request = Request::Resume { prior, through: None };
        let Observation::Resumed(Continuation::Current(current)) = ready(request.execute(&db, MAX_BYTES, 0)).unwrap()
            else { panic!() };
        assert_eq!(current, expected);
        assert_eq!(current.relations.as_ptr(), selected);
        assert_eq!(std::ptr::from_ref(current.dependencies.first().unwrap()), oldest);
        db.head = 7;
        let Continuation::Changes((next, turns)) = ready(resume(&db, current, 7, MAX_BYTES, 2)).unwrap()
            else { panic!() };
        assert_eq!(next.relations.as_ptr(), selected);
        assert_eq!(std::ptr::from_ref(next.dependencies.first().unwrap()), oldest);
        assert_eq!(next.dependencies, expected.dependencies);
        assert_eq!(turns.iter().map(|turn| turn.position).collect::<Vec<_>>(), [6, 7]);
        assert!(turns.iter().all(|turn| turn.edits.is_empty() && turn.schema.is_none()));
        assert_eq!(next, ready(baseline_tracking(&db, expected.relations, expected.dependencies, MAX_BYTES)).unwrap().0);
    }

    #[test]
    fn replay_groups_places_once_and_reuses_the_catalog_buffer_until_a_replacement() {
        let db = Pages { head: 4, additions: [(4, "amount".into())].into(), ..Pages::default() };
        let mut relations = Vec::new();
        for qualified in ["a0.b", "a.z", "a_.a", "a.zz", "aa.a"] {
            let table = TableName::try_from(qualified.to_owned()).unwrap();
            for place in (0..32).rev() { relations.push(relation(&table, &[place])); }
        }
        admit(&mut relations, &BTreeSet::new()).unwrap();
        let initial = ready(catalog(&db, &relations, 1, MAX_BYTES)).unwrap();
        let tables = selected_tables(&relations).collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(tables.len(), 5);
        assert!(tables.iter().all(|table| table.places.len() == 32));
        assert!(tables.iter().map(|table| &table.table).eq(initial.iter().map(|def| &def.table)));
        let mut replay = Replay {
            db: &db, tables, next: Vec::new(), budget: MAX_BYTES, remaining: MAX_BYTES, observed: ObservedUnits::Held(BTreeSet::new()),
        };
        assert!(ready(replay.replacement(2, &initial)).unwrap().is_none());
        let allocation = replay.next.as_ptr();
        assert!(ready(replay.replacement(3, &initial)).unwrap().is_none());
        assert_eq!(allocation, replay.next.as_ptr());
        assert!(ready(replay.edits(3)).unwrap().is_empty());
        assert_eq!(*db.selections.lock().unwrap(), relations);
        let replacement = ready(replay.replacement(4, &initial)).unwrap().unwrap();
        assert_eq!(replacement.as_ptr(), allocation);
        assert_eq!(replacement, ready(catalog(&db, &relations, 4, MAX_BYTES)).unwrap());
        replay.budget = encoded_size(&initial[0]).unwrap();
        assert_eq!(ready(replay.replacement(3, &initial)), Err(Refusal::TooLarge));
        replay.budget = MAX_BYTES;
        assert!(ready(replay.replacement(3, &initial)).unwrap().is_none());
    }

    #[test]
    fn a_replacement_catalog_is_charged_once_and_remains_current_after_quiet_turns() {
        let table = TableName::new("app", "orders").unwrap();
        let mut db = Pages {
            head: 4, additions: [(6, "cost".into()), (30, "quantity".into())].into(), ..Pages::default()
        };
        let baseline = |db: &Pages| {
            ready(baseline_tracking(db, vec![relation(&table, &[5])], BTreeSet::new(), MAX_BYTES)).unwrap().0
        };
        let prior = baseline(&db);
        db.head = 64;
        let first = vec![ready(db.describe(&table, 6)).unwrap()];
        let second = vec![ready(db.describe(&table, 30)).unwrap()];
        let budget = encoded_size(&first).unwrap() + encoded_size(&second).unwrap();
        assert!(matches!(ready(resume(&db, prior.clone(), 64, budget - 1, 60)),
            Ok(Continuation::BudgetExceeded { through: 29 })));
        let Continuation::Changes((tip, turns)) = ready(resume(&db, prior, 64, budget, 60)).unwrap() else { panic!() };
        assert_eq!(tip, baseline(&db));
        assert_eq!(turns.len(), 60);
        let catalogs = turns.iter().filter_map(|turn| turn.schema.as_ref().map(|schema| (turn.position, schema))).collect::<Vec<_>>();
        assert_eq!(catalogs, [(6, &first), (30, &second)]);
        let current = TurnCatalog::Replacement(25);
        assert_eq!(current.current(&turns).unwrap().as_ptr(), catalogs[1].1.as_ptr());
        assert_eq!(TurnCatalog::Replacement(26).current(&turns), Err(Refusal::InvalidHistory));
    }

    #[test]
    fn reopening_checks_all_tip_facts_and_denies_closed_units_before_budget_retry() {
        let mut db = Pages { head: 5, ..Pages::default() };
        let table = TableName::new("app", "orders").unwrap();
        let (prior, _) = ready(baseline_tracking(&db, vec![relation(&table, &[5])], [[1; 32]].into(), MAX_BYTES)).unwrap();
        for changed in [
            SourceTip { writer: [9; 32], ..prior.clone() },
            SourceTip { database: [9; 16], ..prior.clone() },
            SourceTip { incarnation: None, ..prior.clone() },
            SourceTip { ancestry: [9; 32], ..prior.clone() },
            SourceTip { dependencies: BTreeSet::new(), ..prior.clone() },
            SourceTip { relations: vec![relation(&table, &[6])], ..prior.clone() },
            SourceTip { position: 4, ..prior.clone() },
            SourceTip { timestamp_us: 4, ..prior.clone() },
            SourceTip { digest: [9; 32], ..prior.clone() },
        ] {
            let ancestry = Some(changed.ancestry);
            assert!(matches!(ready(opened(&db, changed, ancestry, MAX_BYTES)), Err(Refusal::InvalidHistory)));
        }
        db.head = 6;
        db.closed = [[1; 32], [2; 32]].into();
        assert!(matches!(ready(resume(&db, prior, 6, MAX_BYTES, 0)),
            Ok(Continuation::Invalidated { closed }) if closed == BTreeSet::from([[1; 32]])));
    }
}
