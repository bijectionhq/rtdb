//! Passive state for a writer's open staged publication. Storage and ordering drive this state.

use std::collections::BTreeMap;

use rtdb_fold_persisted::history::StagingPartRef;
use rtdb_typed::submit::{AdapterWriter, HistoryWindow, SubmitGrant};
use rtdb_tx::{publication::{self, Change, Edit, Part, PartError, PartKey, PublicationId}, transact::GuardedWrite};
use rtdb_value::{coord::LogId, hash::Digest, labels::DecisionVisibility};

mod directory;
pub use directory::{Directory, Holding, PreparedStagePart, Reach, StagedPart, StagedUnitRemoval, manifest_across};

/// Where staged pages are allocated during one ordered staging edit, and how their keyring is published before any edit that
/// references them is ordered: the writer's own allocated-page port at N = 1, and the one the writer supplies through
/// [`crate::plane::Plane::publication`] to the shard runtime of a database of shards (SHARD-v2 R37).
#[async_trait::async_trait]
pub trait StagingPages: Send + Sync {
    /// The store the directory, its custody tree and the part bodies are allocated in, and any shard's objects read from.
    fn store(&self) -> &dyn rtdb_fold_persisted::cow_tree::AllocatedPageStore;

    /// Publishes the keyring of every page allocated through [`Self::store`]: called before the edit that references them is
    /// ordered, so a replay of the edit opens them.
    async fn finish(&self) -> rtdb_value::error::Result<()>;

    /// Retires the key custody of every protected payload this ground's database claimed that no root of `roots` references
    /// (R37): `roots` is every staging root that may hold a part, each owner's in a database of shards (SHARD-v2 R37, R57 §7),
    /// read once every edit home posted a seat was appended. Only an operation over writers at rest calls it, so no edit that
    /// names a claimed payload is in flight.
    async fn retire_unheld_payloads(&self, roots: &[rtdb_fold_persisted::history::StagingRoot]) -> rtdb_value::error::Result<()>;

    /// Proves that this exact protected payload's key is durably punctured in both regions.
    async fn staged_payload_retired(&self, page: &rtdb_format::cow_page::RootRef) -> rtdb_value::error::Result<bool>;
}

/// An in-memory page store, which publishes no keyring: the staging ground of tests.
#[async_trait::async_trait]
impl StagingPages for rtdb_fold_persisted::cow_tree::PackedPageStore {
    fn store(&self) -> &dyn rtdb_fold_persisted::cow_tree::AllocatedPageStore { self }

    async fn finish(&self) -> rtdb_value::error::Result<()> { Ok(()) }

    /// An in-memory store claims no key custody, so it holds no protected payload key to retire.
    async fn retire_unheld_payloads(&self, _roots: &[rtdb_fold_persisted::history::StagingRoot]) -> rtdb_value::error::Result<()> {
        Ok(())
    }

    async fn staged_payload_retired(&self, _page: &rtdb_format::cow_page::RootRef) -> rtdb_value::error::Result<bool> {
        Ok(false)
    }
}

/// Where a shard's staged publication parts are edited (SHARD-v2 R37, R57 §7): the pages a staging edit is allocated in, the
/// memory its page work is admitted under, and the staging stock it may charge, in bytes. The writer supplies one to the shard
/// runtime for each operation that stages, settles, abandons or hands off parts, and it serves that operation only.
#[derive(Clone)]
pub struct StagingGround {
    pub pages: std::sync::Arc<dyn StagingPages>,
    pub memory: std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    pub limit: u64,
}

impl StagingGround {
    /// The directory over this ground's pages.
    pub fn directory(&self) -> Directory<'_> { Directory::new(self.pages.store(), &self.memory) }
}

/// A staged-publication verb of a database of shards, which its writer runs through the shard runtime
/// ([`crate::plane::Plane::publication`]) once it has checked the caller's binding, the publication's database and key, and a
/// Publish retry or a completed key at home's receipt: each part lives at the owner of its cells (SHARD-v2 R37, R57 §7).
#[derive(Debug)]
pub enum PublicationOp {
    /// Stage `part` at `key`, replacing the part of digest `expected`; `protected` where it carries units.
    Stage { id: PublicationId, key: PartKey, expected: Option<Digest>, part: Part, protected: Option<ProtectedStage> },
    /// Abandon the publication at `manifest`, under a receipt retained until `expires_at`, judged at the keepers' witnessed
    /// lower bound `witnessed_lo`.
    Abandon { id: PublicationId, manifest: Digest, witnessed_lo: rtdb_value::timestamp::Timestamp, expires_at: rtdb_value::timestamp::Timestamp },
    /// Publish the parts named by `manifest`, with `tail`, as one decision; `expiry` is the caller's grant's, if it holds one.
    /// `turn` is the reservation turn the assembled decision is ordered by (SHARD-v2 R40): the owner or coordinator that decides
    /// it asks home's book, as it does for any turn-bearing decision, and the turn settles with the publication's receipt.
    Publish {
        id: PublicationId, manifest: Digest, tail: Option<Part>, within: Option<HistoryWindow>, visibility: DecisionVisibility,
        expiry: Option<rtdb_value::timestamp::Timestamp>, turn: rtdb_typed::reservation::Turn,
        edep_stamp: Option<u64>,
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        adoption: rtdb_typed::erase::binding::AdoptionEvidence,
    },
}

/// What the Stage of a part that carries units hands the shard runtime (SHARD-v2 R37, §5.1 K3, K9): the writer checked every
/// unit open under the chain's ledgers first, and the shard runtime attaches each unit at its anchor, at each cell its rows
/// write and at the cell the part is staged at, before it captures the part's decision fold set at the custodian and lands it.
#[derive(Debug)]
pub struct ProtectedStage {
    /// The units the part carries, as supplied: a refusal of one names it.
    pub units: std::collections::BTreeSet<Vec<u8>>,
    /// Each bound unit key at each cell its rows write.
    pub registrations: Vec<(rtdb_value::unit_digest::UnitAnchorKey, rtdb_value::cell::Cell)>,
    /// The minter's cell and exact digest for each unit in `registrations`.
    pub anchor_keys: Vec<rtdb_value::unit_digest::UnitAnchorKey>,
    /// The database's own erase-ledger mark the units were checked under, and the lineage's ledger mark.
    pub database_mark: Option<u64>,
    pub lineage: rtdb_fold_core::erasure::LedgerMark,
}

/// What a [`PublicationOp`] answers.
#[derive(Debug)]
pub enum PublicationAnswer {
    /// The part's digest and the manifest of the whole publication across its owners.
    Staged(StagedPart),
    /// The bytes the abandonment released across the owners.
    Abandoned(u64),
    /// The publication's receipt.
    Published(rtdb_tx::transact::Receipt),
}

/// Writer binding and scoped grant established by the adapter before enqueueing an operation.
#[derive(Clone, Copy, Debug)]
pub struct PublicationAdmission {
    pub writer: AdapterWriter,
    pub grant: Option<SubmitGrant>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationError {
    InvalidKey,
    WrongDatabase,
    PartMoved,
    ManifestMoved,
    Empty,
    StagingExhausted,
    InvalidPart(PartError),
}

#[derive(Debug)]
struct HeldPart {
    body: Part,
    digest: Digest,
    bytes: u64,
}

/// A compare-and-replace of one keyed part under one manifest, to be folded once durable.
#[derive(Debug)]
pub struct PartReplacement {
    publication: PublicationId,
    predecessor: Digest,
    address: PartKey,
    expected: Option<Digest>,
    part: HeldPart,
    encoded: Vec<u8>,
}

impl PartReplacement {
    pub fn publication(&self) -> &PublicationId { &self.publication }
    pub fn predecessor(&self) -> Digest { self.predecessor }
    pub fn address(&self) -> &PartKey { &self.address }
    pub fn expected(&self) -> Option<Digest> { self.expected }
    pub fn bytes(&self) -> &[u8] { &self.encoded }
    pub fn digest(&self) -> Digest { self.part.digest }

    pub fn edit(&self) -> Edit {
        Edit {
            publication: self.publication.clone(),
            predecessor_manifest: self.predecessor,
            change: Change::Stage {
                address: self.address.clone(),
                expected: self.expected,
                bytes: self.encoded.clone(),
            },
        }
    }
}

#[derive(Debug)]
pub enum StageDecision {
    AlreadyDurable(Digest),
    Write(PartReplacement),
}

/// The fold of durable Stage records for one still-open publication.
#[derive(Debug)]
pub struct StagedPublication {
    id: PublicationId,
    parts: BTreeMap<PartKey, HeldPart>,
    charged_bytes: u64,
}

impl StagedPublication {
    pub fn new(id: PublicationId) -> Result<Self, PublicationError> {
        if !(16..=64).contains(&id.key.len()) { return Err(PublicationError::InvalidKey); }
        Ok(Self { id, parts: BTreeMap::new(), charged_bytes: 0 })
    }

    pub fn charged_bytes(&self) -> u64 { self.charged_bytes }

    pub fn manifest(&self) -> Digest {
        publication::manifest_digest(self.parts.iter().map(|(address, part)| (address, &part.digest)))
    }

    /// The caller reserves the available bytes from its staging stock before writing the proposal.
    pub fn stage(&self, address: PartKey, expected: Option<Digest>, body: Part, available: u64)
        -> Result<StageDecision, PublicationError>
    {
        if address.name.is_empty() || address.name.len() > rtdb_typed::model::MAX_KEY_BYTES {
            return Err(PublicationError::InvalidKey);
        }
        let encoded = body.encode();
        let digest = StagingPartRef::digest_body(&encoded);
        let previous = self.parts.get(&address);
        if previous.is_some_and(|part| part.digest == digest) {
            return Ok(StageDecision::AlreadyDurable(digest));
        }
        if previous.map(|part| part.digest) != expected { return Err(PublicationError::PartMoved); }
        let bytes = (encoded.len() as u64).checked_add(address.charged_bytes())
            .ok_or(PublicationError::StagingExhausted)?;
        let prior = previous.map_or(0, |part| part.bytes);
        if bytes.saturating_sub(prior) > available
            || (self.charged_bytes - prior).checked_add(bytes).is_none()
        {
            return Err(PublicationError::StagingExhausted);
        }
        Ok(StageDecision::Write(PartReplacement {
            publication: self.id.clone(), predecessor: self.manifest(), address, expected,
            part: HeldPart { body, digest, bytes }, encoded,
        }))
    }

    /// Recover the already admitted charge from the durable payload.
    pub fn recover_stage(&self, address: PartKey, expected: Option<Digest>, bytes: &[u8])
        -> Result<StageDecision, PublicationError>
    {
        let part = Part::decode(bytes).map_err(PublicationError::InvalidPart)?;
        self.stage(address, expected, part, u64::MAX)
    }

    /// Apply the acknowledged replacement. Failed proposals leave the fold untouched.
    pub fn apply_durable(&mut self, replacement: PartReplacement) -> Result<(), PublicationError> {
        let PartReplacement { publication, predecessor, address, part, .. } = replacement;
        if publication != self.id || predecessor != self.manifest() { return Err(PublicationError::ManifestMoved); }
        let prior = self.parts.get(&address).map_or(0, |part| part.bytes);
        self.charged_bytes = (self.charged_bytes - prior).checked_add(part.bytes).ok_or(PublicationError::StagingExhausted)?;
        self.parts.insert(address, part);
        Ok(())
    }

    /// Construct the one decision that Publish orders. A refusal leaves the publication open.
    pub fn prepare_publish(
        &self, manifest: Digest, tail: Option<&Part>, within: Option<HistoryWindow>, visibility: DecisionVisibility,
    ) -> Result<GuardedWrite, PublicationError> {
        if self.parts.is_empty() { return Err(PublicationError::Empty); }
        if self.manifest() != manifest { return Err(PublicationError::ManifestMoved); }
        let parts = self.parts.values().map(|part| &part.body).chain(tail);
        let submit = publication::join(self.id.database, self.id.key.clone(), within, parts)
            .map_err(PublicationError::InvalidPart)?;
        GuardedWrite::publication_admitted(self.id.principal, submit, manifest, tail, visibility)
            .restrict_to_staged_reader_scope(self.parts.values().map(|part| &part.body))
            .with_publication_premises(self.parts.values().map(|part| &part.body).chain(tail))
            .map_err(|_| PublicationError::InvalidPart(PartError::InvalidEncoding))
    }
}

/// Passive fold of acknowledged edits in a single database.
///
/// The ordering owner supplies the stock limit on admission and replays acknowledged records without consulting
/// today's limit. A limit reduction can therefore prevent growth without destroying admitted parts.
#[derive(Debug)]
pub struct PublicationJournal {
    database: LogId,
    open: BTreeMap<PublicationId, StagedPublication>,
    charged_bytes: u64,
}

impl PublicationJournal {
    pub fn new(database: LogId) -> Self {
        Self { database, open: BTreeMap::new(), charged_bytes: 0 }
    }

    pub fn get(&self, id: &PublicationId) -> Option<&StagedPublication> { self.open.get(id) }

    pub fn charged_bytes(&self) -> u64 { self.charged_bytes }

    pub fn stage(
        &self, id: &PublicationId, address: PartKey, expected: Option<Digest>, body: Part, limit: u64,
    ) -> Result<StageDecision, PublicationError> {
        self.require_database(id)?;
        let available = limit.saturating_sub(self.charged_bytes);
        match self.open.get(id) {
            Some(held) => held.stage(address, expected, body, available),
            None => StagedPublication::new(id.clone())?.stage(address, expected, body, available),
        }
    }

    /// Only the current manifest can be abandoned. The resulting edit releases all of its charge on acknowledgement.
    pub fn abandon(&self, id: &PublicationId, manifest: Digest) -> Result<Edit, PublicationError> {
        self.require_database(id)?;
        self.require_manifest(id, manifest)?;
        Ok(Edit { publication: id.clone(), predecessor_manifest: manifest, change: Change::Abandon })
    }

    /// Fold an edit from an authenticated durable prefix. Returns the bytes an Abandon released.
    pub fn apply_durable(&mut self, edit: Edit) -> Result<u64, PublicationError> {
        let Edit { publication, predecessor_manifest, change } = edit;
        self.require_database(&publication)?;
        match change {
            Change::Stage { address, expected, bytes } => {
                let mut vacant = None;
                let held = match self.open.get_mut(&publication) {
                    Some(held) => held,
                    None => vacant.insert(StagedPublication::new(publication.clone())?),
                };
                if held.manifest() != predecessor_manifest { return Err(PublicationError::ManifestMoved); }
                let StageDecision::Write(replacement) = held.recover_stage(address, expected, &bytes)?
                    else { return Err(PublicationError::PartMoved) };
                let prior = held.parts.get(&replacement.address).map_or(0, |part| part.bytes);
                let charged = (self.charged_bytes - prior).checked_add(replacement.part.bytes)
                    .ok_or(PublicationError::StagingExhausted)?;
                held.apply_durable(replacement)?;
                if let Some(held) = vacant { self.open.insert(publication, held); }
                self.charged_bytes = charged;
                Ok(0)
            }
            Change::Abandon => {
                let released = self.require_manifest(&publication, predecessor_manifest)?.charged_bytes();
                self.open.remove(&publication);
                self.charged_bytes -= released;
                Ok(released)
            }
        }
    }

    fn require_database(&self, id: &PublicationId) -> Result<(), PublicationError> {
        if id.database != self.database { return Err(PublicationError::WrongDatabase); }
        Ok(())
    }

    fn require_manifest(&self, id: &PublicationId, manifest: Digest) -> Result<&StagedPublication, PublicationError> {
        let held = self.open.get(id).ok_or(PublicationError::Empty)?;
        if held.manifest() != manifest { return Err(PublicationError::ManifestMoved); }
        Ok(held)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_tx::publication::PartCell;
    use rtdb_value::cell::Cell;
    use rtdb_typed::submit::Mutation;
    use rtdb_typed::model::TableName;

    use super::*;

    fn publication() -> StagedPublication {
        StagedPublication::new(PublicationId {
            database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16],
        }).unwrap()
    }

    fn address(cell: PartCell, name: u8) -> PartKey { PartKey { cell, name: vec![name] } }

    fn body(id: u8) -> Part {
        Part::new(Vec::new(), vec![Mutation::Delete {
            table: TableName::new("app", "rows").unwrap(), place: vec![1], id: vec![id],
        }], None).unwrap()
    }

    fn replacement(decision: StageDecision) -> PartReplacement {
        let StageDecision::Write(write) = decision else { panic!("replacement") };
        write
    }

    #[test]
    fn a_staged_part_charges_after_acknowledgement_and_its_retry_does_not_spend_twice() {
        let mut staging = publication();
        let key = address(PartCell::HOME, 5);
        let write = replacement(staging.stage(key.clone(), None, body(5), 512).unwrap());
        let mut recovered = publication();
        let replay = replacement(recovered.recover_stage(key.clone(), None, write.bytes()).unwrap());
        let digest = write.digest();
        let bytes = write.bytes().len() as u64 + key.charged_bytes();
        assert_eq!(staging.charged_bytes(), 0);
        staging.apply_durable(write).unwrap();
        recovered.apply_durable(replay).unwrap();
        assert_eq!(staging.charged_bytes(), bytes);
        assert_eq!(staging.manifest(), recovered.manifest());
        assert!(matches!(staging.stage(key.clone(), None, body(5), 0).unwrap(),
            StageDecision::AlreadyDurable(held) if held == digest));
        assert!(matches!(staging.stage(key.clone(), None, body(6), 512), Err(PublicationError::PartMoved)));
        assert!(matches!(staging.stage(address(PartCell::HOME, 9), None, body(6), 0), Err(PublicationError::StagingExhausted)));
        let previous = staging.manifest();
        let changed = replacement(staging.stage(key, Some(digest), body(6), 0).unwrap());
        staging.apply_durable(changed).unwrap();
        assert_eq!(staging.charged_bytes(), bytes);
        assert!(matches!(staging.prepare_publish(previous, None, None, DecisionVisibility::unrestricted()),
            Err(PublicationError::ManifestMoved)));
    }

    #[test]
    fn a_publish_is_one_decision_with_every_part_in_manifest_order() {
        let mut staging = publication();
        for (cell, name, id) in [(PartCell::at(Cell::At(1)), 1, 3), (PartCell::HOME, 2, 2), (PartCell::HOME, 1, 1)] {
            let write = replacement(staging.stage(address(cell, name), None, body(id), 512).unwrap());
            staging.apply_durable(write).unwrap();
        }
        let terminal = body(4);
        let write = staging.prepare_publish(staging.manifest(), Some(&terminal), None, DecisionVisibility::unrestricted()).unwrap();
        let (principal, submit) = write.adapter_submit().unwrap();
        assert_eq!(*principal, [2; 32]);
        let ids = submit.ops.iter().map(|op| match op {
            Mutation::Delete { id, .. } => id[0],
            other => panic!("unexpected mutation {other:?}"),
        }).collect::<Vec<_>>();
        assert_eq!(ids, [1, 2, 3, 4]);
    }

    #[test]
    fn publication_journal_replays_replacements_and_releases_only_the_abandoned_manifest() {
        let id = publication().id;
        let mut journal = PublicationJournal::new(id.database);
        let mut recovered = PublicationJournal::new(id.database);
        let key = address(PartCell::HOME, 5);
        let first = replacement(journal.stage(&id, key.clone(), None, body(5), 512).unwrap());
        let bytes = first.bytes().len() as u64 + key.charged_bytes();
        let digest = first.digest();
        let first = first.edit();
        assert_eq!(journal.charged_bytes(), 0);
        journal.apply_durable(first.clone()).unwrap();
        recovered.apply_durable(Edit::decode(&first.encode()).unwrap()).unwrap();
        let before = journal.get(&id).unwrap().manifest();
        let other = PublicationId { key: vec![7; 16], ..id.clone() };
        assert!(matches!(journal.stage(&other, key.clone(), None, body(7), bytes), Err(PublicationError::StagingExhausted)));
        let stale_abandon = journal.abandon(&id, before).unwrap();
        let changed = replacement(journal.stage(&id, key, Some(digest), body(6), bytes).unwrap()).edit();
        journal.apply_durable(changed.clone()).unwrap();
        recovered.apply_durable(Edit::decode(&changed.encode()).unwrap()).unwrap();
        assert_eq!(journal.apply_durable(stale_abandon), Err(PublicationError::ManifestMoved));
        assert_eq!(journal.charged_bytes(), bytes);
        let abandon = journal.abandon(&id, journal.get(&id).unwrap().manifest()).unwrap();
        assert_eq!(journal.apply_durable(abandon.clone()), Ok(bytes));
        assert_eq!(recovered.apply_durable(Edit::decode(&abandon.encode()).unwrap()), Ok(bytes));
        assert_eq!(recovered.apply_durable(abandon), Err(PublicationError::Empty));
        assert_eq!(journal.charged_bytes(), 0);
        assert_eq!(recovered.charged_bytes(), 0);
        assert!(recovered.get(&id).is_none());
    }
}
