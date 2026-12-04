//! The adapter's erase action: the one entry point a route calls, over this database's ordinary erase.
//!
//! The erase is an ordinary `Erase` transaction under the request's key, so an identical retry returns the original
//! receipt and a different request under the same key is refused. Its descendants read it through the issuer's erase
//! ledger, as they read any other erase. The permit digest rides in the erase record for audit and is never judged.
//!
//! A family erase is an erase by the lineage root: its descendants are the whole family, so the root's erase job
//! reaches ancestors' siblings and their descendants with no scope of its own.
//! A predicate resolves to every entity its ranges hold in any version at or below the latest cut, and a retry under a key that already has a
//! receipt answers with that receipt rather than resolving again, since the erase it recorded hides what it resolved.
//! The predicate is sealed under the erase's own predicate key before the erase transacts, and its ledger entry names
//! the sealed record, so each fork descendant resolves it against its own rows (`erase_predicate`).
//! The digest of each request's selector is recorded create-only under its key before the erase is, so a retry or a
//! racing request naming another predicate, or keys, under that key is refused as a conflict rather than answered
//! with the receipt.
//! What the selector resolved to is recorded create-only beside it before the erase transacts, by keyed iid alone,
//! since an id is often the very value erased: the iids it names and those of the keys that named nothing. A retry
//! erases and answers from that record, so it reports what the first attempt resolved, echoing its own unmatched keys
//! where they derive the recorded iids.
//! A keys erase resolves against every version this database ever held and erases every id each key may name, held or
//! not, since a descendant may hold it; what it reports resolved and unmatched is what this database holds. A predicate
//! that resolved nothing transacts no erase at all, and is refused from a database with a fork child, whose rows no
//! entry would carry it to.
//! The first answer records the digest of its cut's frame create-only beside the selection, so that a retry reports it
//! once the log no longer holds the frame. Each attempt records, create-only and before it transacts, the head it commits
//! above. A retry that finds no receipt erases only once it can tell that no attempt committed: none answered, and the
//! log holds every record since the first attempt with none under its key. Otherwise it is refused [`KEY_EXPIRED`], so
//! an erase never commits twice.

use std::collections::BTreeSet;

use crate::log_entry::RecordLog;

use rtdb_format::data::StoredOperation;
use rtdb_index::{catalog::{Limits, UnpublishedBudget}, fold_meta::EraseBy, store::StoreReads as _};
use rtdb_query::ReadKey;
use rtdb_tx::transact::{Erasure, Op, Outcome, Transact, Window};
use rtdb_types::{
    Anomaly, AnomalyCategory, ERASE_FAMILY_FORBIDDEN, EntityId, ErasePredicate, Iid, KEY_EXPIRED, NOT_ERASABLE, OverloadCause, Result, TableRef, Timestamp,
    UNKNOWN_TABLE, rtdb_v1::Basis,
};

use super::MultiDatabase;

/// Which rows an erase names: entity keys, or the entities whose id a predicate holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSelector {
    Keys(Vec<EraseKey>),
    Predicate(ErasePredicate),
}

/// One key an erase names: an adapter key, naming the entity whose binary or string id it spells, or a typed id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum EraseKey {
    Bytes(Vec<u8>),
    Id(EntityId),
}

/// Which databases an erase reaches: the issuer and the databases forked from it, or its whole lineage family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseReach {
    IssuerAndDescendants,
    Family,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseRows {
    pub table: TableRef,
    /// The transaction key the erase is recorded under, already scoped to the requesting principal.
    pub key: Vec<u8>,
    pub permit_digest: [u8; 32],
    pub selector: EraseSelector,
    pub reach: EraseReach,
}

/// A recorded erase: its own cut, at its admission time, and its legal deadline, with the number of entities this
/// database holds under its selector and the keys under which it holds none.
/// A predicate that resolved nothing transacted no erase: its cut is the one it resolved at, and its deadline that cut's time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasedRows {
    pub basis: Basis,
    pub system_time: Timestamp,
    pub erase_by: Timestamp,
    pub resolved: u64,
    pub unmatched: Vec<EraseKey>,
    /// The digest of the frame at the cut, as a read's evidence names it ([`MultiDatabase::adapter_frame_digest`]);
    /// none at position zero.
    pub frame_digest: Option<[u8; 32]>,
    /// The databases the erase covers: this one and every descendant its lineage manifests named once its admission
    /// time was fixed; none where it transacted no erase.
    pub scope: Vec<uuid::Uuid>,
    /// `T_INFLIGHT` as this database answered: no work opened before the erase is served past its admission time plus
    /// this.
    pub inflight: std::time::Duration,
}

/// What an erase request's selector resolved to, recorded under its key before the erase transacts: keyed iids and
/// the cut it resolved at, never an id.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Selection {
    resolved: BTreeSet<Iid>,
    unmatched: BTreeSet<Iid>,
    basis: Basis,
    system_time: Timestamp,
}

impl MultiDatabase {
    /// Erases every version of the selected rows at or before the erase's admission time, here and, through its erase
    /// job, in the databases forked from this one.
    /// A table dropped since keeps its history readable as of a cut before the drop, so it is erased like any other.
    /// Refuses `UNKNOWN_TABLE` for a table never defined, `NOT_ERASABLE` for one not declared erasable,
    /// `ERASE_FAMILY_FORBIDDEN` for a family erase from a database that is not its lineage root, `Overloaded{erase}`
    /// while more than [`MultiOptions::erase_backlog`](crate::MultiOptions) of this database's erases wait for their
    /// erase job, `Overloaded{UnpublishedBytes}` for a predicate whose ranges hold more than [`PREDICATE_READ_BYTES`],
    /// and [`PREDICATE_ERASE_WITH_DESCENDANTS`] for a predicate that names no row here from a database with a fork child.
    pub async fn erase_rows(&mut self, request: EraseRows) -> Result<ErasedRows> {
        let EraseRows { table, key, permit_digest, selector, reach } = request;
        self.refresh().await?;
        let head = self.head();
        if reach == EraseReach::Family && !self.is_lineage_root(&head.meta).await? {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, ERASE_FAMILY_FORBIDDEN,
                "Only the lineage root may erase across its family"));
        }
        let erasable = match head.meta.definition(&table, head.meta.head().basis) {
            Some(definition) => definition.erasable,
            None if head.snapshot.tables().contains(&table) => false,
            _ => return Err(Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_TABLE, format!("The table {table} is not defined"))),
        };
        if !erasable {
            return Err(Anomaly::incorrect(NOT_ERASABLE, format!("The table {table} is not declared erasable")));
        }
        self.require_erase_backlog().await?;
        self.record_selector(&key, &table, &selector).await?;
        let iids = head.snapshot.lineage_keys().table(&table);
        let (requested, predicate): (Vec<EraseKey>, Option<ErasePredicate>) = match &selector {
            EraseSelector::Keys(keys) => (keys.clone(), None),
            EraseSelector::Predicate(predicate) => (Vec::new(), Some(predicate.clone())),
        };
        let (selection, ids) = match self.recorded_selection(&key).await? {
            Some(selection) => (selection, None),
            None => {
                let cut = head.cut();
                let (ids, unmatched) = match selector {
                    EraseSelector::Keys(keys) => self.ids_of(&table, &keys).await?,
                    EraseSelector::Predicate(predicate) => (self.keys_in(&table, &predicate).await?, Vec::new()),
                };
                let selection = Selection {
                    resolved: ids.iter().map(|id| iids.of(id)).collect(),
                    unmatched: unmatched.iter().map(|key| key_iid(&iids, key)).collect(),
                    basis: cut.basis,
                    system_time: cut.system_time,
                };
                let recorded = self.record_selection(&key, &selection).await?;
                (recorded.clone(), (recorded == selection).then_some(ids))
            }
        };
        let unmatched: Vec<EraseKey> = requested.iter().filter(|key| selection.unmatched.contains(&key_iid(&iids, key))).cloned().collect();
        let echoed: BTreeSet<Iid> = unmatched.iter().map(|key| key_iid(&iids, key)).collect();
        if echoed != selection.unmatched {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-key", "The key belongs to an erase of other rows"));
        }
        let resolved = selection.resolved.len() as u64;
        let by_keys = !requested.is_empty();
        if resolved == 0 && !by_keys {
            self.require_no_fork_child().await?;
            let frame_digest = self.erase_frame(&key, selection.basis.position()).await?;
            return Ok(ErasedRows {
                basis: selection.basis, system_time: selection.system_time, erase_by: selection.system_time, resolved, unmatched,
                frame_digest, scope: Vec::new(), inflight: self.options.erase_inflight.duration(),
            });
        }
        let receipt = match self.recorded_receipt(&key).await? {
            Some(receipt) => receipt,
            None => {
                if !self.never_committed(&key).await? {
                    return Err(Anomaly::new(AnomalyCategory::NotFound, KEY_EXPIRED,
                        "An erase under this key may have committed, and its receipt is no longer retained"));
                }
                self.record_attempt(&key).await?;
                let ids = match ids {
                    _ if by_keys => requested.iter().flat_map(named_ids).collect::<BTreeSet<_>>().into_iter().collect(),
                    Some(ids) => ids,
                    None => self.ids_at(&table, &selection.resolved).await?,
                };
                if let Some(predicate) = &predicate {
                    self.seal_predicate(&key, predicate).await?;
                }
                self.transact(&Transact {
                    key: key.clone(),
                    require: vec![],
                    window: Window::default(),
                    guards: vec![],
                    ops: vec![Op::Erase { table, ids, permit_digest: Some(permit_digest) }],
                    otherwise: vec![],
                    requires: vec![],
                    custody_request_digest: None,
                    request_memory: None,
                }).await?
            }
        };
        self.erased(&key, receipt, resolved, unmatched).await
    }

    /// Whether no erase under `key`, whose receipt this database no longer holds, can have committed: none answered,
    /// and none attempted, or the log holds every record since the first attempt and none of them is a transaction
    /// under `key`. A retry that cannot tell is refused [`KEY_EXPIRED`] rather than erasing twice.
    async fn never_committed(&self, key: &[u8]) -> Result<bool> {
        if self.recorded_frame(key).await?.is_some() { return Ok(false); }
        let Some(from) = crate::domain::erase_progress::attempt(self.store.as_ref(), &self.options.domain, self.options.database, key).await?
        else { return Ok(true) };
        Ok(self.committed_since(key, from).await? == Some(false))
    }

    /// Records the head the erase request under `key` is about to commit above, before it transacts.
    async fn record_attempt(&self, key: &[u8]) -> Result<()> {
        let from = self.head().cut().basis.position();
        let publication = self.publications().publication();
        crate::domain::erase_progress::record_attempt(publication.store.as_ref(), &self.options.domain, self.options.database, key, from)
            .await?;
        Ok(publication.keys.publish().await?)
    }

    /// Whether the log holds a transaction under `key` committed above position `from`: `None` where it no longer holds
    /// every record above `from`, or more than [`ATTEMPT_SCAN_RECORDS`] lie above it.
    async fn committed_since(&self, key: &[u8], from: u64) -> Result<Option<bool>> {
        let (start, floor, head) = {
            let state = self.state();
            (state.coordinates.lsn(from)?, state.log_floor, state.head)
        };
        if start < floor || head.0.saturating_sub(start.0) > ATTEMPT_SCAN_RECORDS { return Ok(None); }
        let mut next = start.0.saturating_add(1);
        while next <= head.0 {
            let page = match self.db_log.read(rtdb_logkeeper::Lsn(next)).await {
                Ok(page) => page,
                Err(rtdb_logkeeper::DbLogError::Trimmed { .. }) => return Ok(None),
                Err(error) => return Err(rtdb_log::db_log::db_log_error(error)),
            };
            let mut read = None;
            for (at, bytes) in page.records.into_iter().filter(|(at, _)| at.0 >= next && at.0 <= head.0) {
                read = Some(at.0);
                if let rtdb_format::db_log::Record::Tx { payload, .. } = self.db_log.decode(at, &bytes)?.record
                    && let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::transact::TransactionRecord::decode(&payload)?
                    && tx.receipt().key == key
                {
                    return Ok(Some(true));
                }
            }
            let Some(read) = read else { return Ok(None) };
            next = read.saturating_add(1);
        }
        Ok(Some(false))
    }

    /// The frame digest of the cut at `position` the erase request under `key` answers: the one its first answer
    /// recorded, else read from the log and recorded create-only, so that a retry answers it once the log no longer
    /// holds the frame. Refuses `rtdb.adapter/frame-unavailable` for a first answer whose frame the log no longer holds.
    async fn erase_frame(&self, key: &[u8], position: u64) -> Result<Option<[u8; 32]>> {
        if let Some(recorded) = self.recorded_frame(key).await? {
            return Ok(recorded);
        }
        let digest = match position {
            0 => None,
            position => Some(self.adapter_frame_digest(position).await?),
        };
        let publication = self.publications().publication();
        crate::domain::erase_progress::record_frame(
            publication.store.as_ref(), &self.options.domain, self.options.database, key,
            digest.map_or_else(bytes::Bytes::new, |digest| bytes::Bytes::copy_from_slice(&digest)),
        ).await?;
        publication.keys.publish().await?;
        self.recorded_frame(key).await?
            .ok_or_else(|| Anomaly::fault("rtdb/erase-frame", "An erase's recorded frame does not read back"))
    }

    /// The frame digest the erase request under `key` answered with, where it has answered: `Some(None)` at position zero.
    async fn recorded_frame(&self, key: &[u8]) -> Result<Option<Option<[u8; 32]>>> {
        let Some(bytes) = crate::domain::erase_progress::frame(self.store.as_ref(), &self.options.domain, self.options.database, key).await?
        else { return Ok(None) };
        if bytes.is_empty() { return Ok(Some(None)); }
        <[u8; 32]>::try_from(bytes.as_ref()).map(|digest| Some(Some(digest)))
            .map_err(|_| Anomaly::fault("rtdb/erase-frame", "An erase's recorded frame digest is not 32 bytes"))
    }

    /// What a recorded erase's receipt reports to the adapter, with what its selector resolved to.
    async fn erased(
        &self, key: &[u8], receipt: rtdb_tx::transact::Receipt, resolved: u64, unmatched: Vec<EraseKey>,
    ) -> Result<ErasedRows> {
        match receipt.outcome {
            Outcome::Then => {}
            Outcome::Refused { error } => return Err(error),
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "An erase recorded an outcome other than its effect")),
        }
        let erase_by = match (self.head().meta.erase_by(receipt.basis.position()), receipt.erasure) {
            (EraseBy::Due(deadline), _) | (_, Some(Erasure::Armed { unreadable_by: deadline })) => deadline,
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "A recorded erase has no legal deadline")),
        };
        let frame_digest = self.erase_frame(key, receipt.basis.position()).await?;
        let scope = crate::domain::erase_ledger::entry(self.store.as_ref(), &self.options.domain, self.options.database, receipt.basis.position())
            .await?.scope();
        Ok(ErasedRows {
            basis: receipt.basis, system_time: receipt.system_time, erase_by, resolved, unmatched, frame_digest, scope,
            inflight: self.options.erase_inflight.duration(),
        })
    }
}

impl MultiDatabase {
    /// Refuses `Overloaded{erase}` once this database's erase ledger holds more than `erase_backlog` entries its erase
    /// job has not yet covered this database for. A pass covers a ledger's entries in position order, so counting from
    /// the newest stops at the first covered one, after at most `erase_backlog + 2` coverage reads.
    async fn require_erase_backlog(&self) -> Result<()> {
        let store = self.store.as_ref();
        let (domain, database) = (self.options.domain.as_str(), self.options.database);
        let mut waiting = 0;
        for position in crate::domain::erase_ledger::listed(store, domain, database).await?.into_iter().rev() {
            if crate::domain::erase_progress::covered(store, domain, database, position).await?.contains_key(&database) {
                break;
            }
            waiting += 1;
            if waiting > self.options.erase_backlog {
                return Err(Anomaly::overloaded_with(OverloadCause::Erase,
                    format!("{waiting} erases wait for their erase job, above the backlog of {}", self.options.erase_backlog)));
            }
        }
        Ok(())
    }
}

/// The refusal of a predicate erase that names no row of a database with a fork child: with nothing to erase here it
/// transacts no erase, so no ledger entry carries the predicate to the rows a descendant alone holds; its caller erases
/// them by keys, which reach every descendant, or from the descendant.
pub const PREDICATE_ERASE_WITH_DESCENDANTS: &str = "rtdb/predicate-erase-with-descendants";

impl MultiDatabase {
    /// Refuses [`PREDICATE_ERASE_WITH_DESCENDANTS`] while this database's lineage manifest names a fork child.
    async fn require_no_fork_child(&self) -> Result<()> {
        let manifest = crate::domain::lineage_manifest(self.store.as_ref(), self.options.database).await?;
        if manifest.children.is_empty() { return Ok(()); }
        Err(Anomaly::unsupported(PREDICATE_ERASE_WITH_DESCENDANTS,
            "A predicate that names no row here carries no erase to a fork child; erase its rows by keys, which reach every descendant"))
    }
}

/// The most log records a retry reads to learn whether an earlier attempt under its key committed; past it, the retry
/// cannot tell and is refused [`KEY_EXPIRED`].
const ATTEMPT_SCAN_RECORDS: u64 = 1 << 16;

/// The most bytes a predicate's resolve reads at the latest cut; a predicate over more is refused
/// `Overloaded{UnpublishedBytes}`, and its caller erases the rows by keys in smaller ranges.
pub const PREDICATE_READ_BYTES: u64 = 64 << 20;

impl MultiDatabase {
    /// Whether this database holds its lineage family's root authority: it has no ancestor, or every ancestor it has
    /// was declared lost and succeeded, through the losses, by this database.
    async fn is_lineage_root(&self, meta: &rtdb_index::fold_meta::FoldMeta) -> Result<bool> {
        let ancestors: Vec<uuid::Uuid> = meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        if ancestors.is_empty() { return Ok(true); }
        let lost = crate::domain::loss_links(self.store.as_ref(), ancestors.iter().copied()).await?;
        let mut successor = self.options.database;
        for ancestor in ancestors {
            if !lost.contains(&(ancestor, successor)) { return Ok(false); }
            successor = ancestor;
        }
        Ok(true)
    }

    /// Records the digest of `selector` over `table` under the erase's `key`, refusing `rtdb/idempotency-key` where the
    /// key already records another: its receipt, or the erase still in flight under it, is another request's.
    async fn record_selector(&self, key: &[u8], table: &TableRef, selector: &EraseSelector) -> Result<()> {
        let publication = self.publications().publication();
        crate::domain::erase_progress::claim_selector(
            publication.store.as_ref(), &self.options.domain, self.options.database, key, selector_digest(table, selector),
        ).await?;
        Ok(publication.keys.publish().await?)
    }

    /// What the erase request under `key` resolved to, where a first attempt recorded it.
    async fn recorded_selection(&self, key: &[u8]) -> Result<Option<Selection>> {
        crate::domain::erase_progress::selection(self.store.as_ref(), &self.options.domain, self.options.database, key).await?
            .map(|bytes| ciborium::from_reader(bytes.as_ref()).map_err(|error| Anomaly::fault("rtdb/erase-selection", error.to_string())))
            .transpose()
    }

    /// Records `selection` under `key` create-only, and answers the one recorded: a racing attempt's, where it won.
    async fn record_selection(&self, key: &[u8], selection: &Selection) -> Result<Selection> {
        let mut bytes = Vec::new();
        ciborium::into_writer(selection, &mut bytes).map_err(|error| Anomaly::fault("rtdb/erase-selection", error.to_string()))?;
        let publication = self.publications().publication();
        crate::domain::erase_progress::record_selection(publication.store.as_ref(), &self.options.domain, self.options.database, key, bytes.into())
            .await?;
        publication.keys.publish().await?;
        self.recorded_selection(key).await?
            .ok_or_else(|| Anomaly::fault("rtdb/erase-selection", "An erase's recorded selection does not read back"))
    }

    /// The receipt recorded under `key`, or `None` while none is.
    async fn recorded_receipt(&mut self, key: &[u8]) -> Result<Option<rtdb_tx::transact::Receipt>> {
        match self.tx_status(key).await {
            Ok(receipt) => Ok(Some(receipt)),
            Err(error) if error.code == "rtdb/unknown-transaction" => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// What `keys` name in `table`: the ids of the entities this database holds under them, put at any system or valid
    /// time, deleted ones and those only a historical file holds included, and the keys under which it holds none.
    /// An adapter key names the entities whose binary or string id it spells; a typed id names its own entity.
    async fn ids_of(&self, table: &TableRef, keys: &[EraseKey]) -> Result<(Vec<EntityId>, Vec<EraseKey>)> {
        let head = self.head();
        let iids = head.snapshot.lineage_keys().table(table);
        let points: BTreeSet<Iid> = keys.iter().flat_map(named_ids).map(|id| iids.of(&id)).collect();
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let held = rtdb_query::entities_ever(&head, &self.buffers, table, None, &points, &mut admission).await?;
        let unmatched = keys.iter()
            .filter(|key| !named_ids(key).iter().any(|id| held.contains_key(&iids.of(id))))
            .cloned().collect();
        Ok((held.into_values().collect(), unmatched))
    }

    /// The ids of the entities `iids` name in `table`, read from the rows they were put with: a retry recovers what its
    /// first attempt resolved without the record holding an id.
    async fn ids_at(&self, table: &TableRef, iids: &BTreeSet<Iid>) -> Result<Vec<EntityId>> {
        let head = self.head();
        let reads: BTreeSet<ReadKey> = iids.iter().map(|iid| ReadKey::Point { table: table.clone(), iid: *iid }).collect();
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let read = rtdb_query::prefetch(&head, &self.buffers, &reads, head.cut(), &mut admission).await?;
        iids.iter().map(|iid| entity_id(read.point(table, *iid)?)).collect()
    }

    /// The entities `predicate` holds: each whose `_id` it matches in some version at or below the latest cut, at any
    /// system or valid time, deleted ones and those only a historical file holds included.
    async fn keys_in(&self, table: &TableRef, predicate: &ErasePredicate) -> Result<Vec<EntityId>> {
        let head = self.head();
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let held = rtdb_query::entities_ever(&head, &self.buffers, table, Some(predicate), &BTreeSet::new(), &mut admission).await?;
        Ok(held.into_values().collect())
    }
}

/// The id an entity's `events` put it under, of whatever type: the keyed iid an erase derives is of that id, so a
/// string id read back as bytes would erase another entity.
fn entity_id(events: &[rtdb_format::data::StoredEvent]) -> Result<EntityId> {
    events.iter().find_map(|event| match &event.operation {
        StoredOperation::Put(cells) => cells.get("_id").map(rtdb_types::Value::owned_entity_id),
        _ => None,
    }).ok_or_else(|| Anomaly::fault("rtdb/erase-selector", "A range read an entity with no put naming its id"))?
}

/// Every id `key` may name: the binary id and the string id its bytes spell, or the typed id itself. A keys erase
/// erases each, whether or not the issuer holds it, since a descendant may.
fn named_ids(key: &EraseKey) -> Vec<EntityId> {
    match key {
        EraseKey::Bytes(bytes) => std::iter::once(EntityId::Binary(bytes.clone()))
            .chain(std::str::from_utf8(bytes).ok().map(|text| EntityId::String(text.to_owned())))
            .collect(),
        EraseKey::Id(id) => vec![id.clone()],
    }
}

/// The keyed iid `key` is recorded by where it names nothing: a key's as the binary id it spells.
fn key_iid(iids: &rtdb_types::TableIids, key: &EraseKey) -> Iid {
    match key {
        EraseKey::Bytes(bytes) => iids.of(&EntityId::Binary(bytes.clone())),
        EraseKey::Id(id) => iids.of(id),
    }
}

/// What an erase request selects, as one digest: its table and its keys or predicate ranges, in request order.
fn selector_digest(table: &TableRef, selector: &EraseSelector) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new();
    let mut field = |bytes: &[u8]| {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    };
    field(table.to_string().as_bytes());
    match selector {
        EraseSelector::Keys(keys) => {
            field(b"keys");
            for key in keys {
                match key {
                    EraseKey::Bytes(key) => field(key),
                    EraseKey::Id(id) => {
                        let mut encoded = Vec::new();
                        ciborium::into_writer(id, &mut encoded).expect("an entity id encodes");
                        field(b"id");
                        field(&encoded);
                    }
                }
            }
        }
        EraseSelector::Predicate(predicate) => {
            field(b"predicate");
            for range in predicate.ranges() {
                field(range.start());
                match range.end() {
                    Some(end) => { field(b"to"); field(end); }
                    None => field(b"open"),
                }
            }
        }
    }
    hash.finalize().into()
}
