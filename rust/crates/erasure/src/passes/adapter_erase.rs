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
//! A table placed by a column other than `_id` keys each row at the place of its locality value (SHARD-v1 §7), which an
//! id alone does not name: its keys and predicates resolve by a scan of the rows it holds, the selection records the
//! iids they are held under, and the erase names each row by its id and locality value, so a keys erase there erases
//! only the rows this database holds.

use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::meta::FoldMetaView;
use std::collections::BTreeSet;

use rtdb_format::data::StoredOperation;
use rtdb_fold_persisted::meta::store_rows::StoreReads as _;
use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
use rtdb_reclaim::erase::receipt::{armed_deadline, open_deadline};
use rtdb_fold_persisted::persisted::ReadKey;
use rtdb_tx::adapter_erase::{EraseKey, EraseReach, EraseRows, EraseSeal, EraseSelector, ErasedRows, ExpectedHead};
use rtdb_tx::request::{ErasureRequest, PlacedEraseRow};
use rtdb_tx::transaction_api::settlement::Outcome;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, ERASE_FAMILY_FORBIDDEN, KEY_EXPIRED, NOT_ERASABLE, Result, UNKNOWN_TABLE}, id::{EntityId, Iid, TableRef}, timestamp::Timestamp, coord::Cut as Basis},
    std::collections::BTreeMap,
    rtdb_fold_persisted::erase_predicate::ErasePredicate,
};

use crate::erasure_writer::{EraseSite, PREDICATE_READ_BYTES, Publication, WriterHandle};
#[cfg(test)]
use crate::erasure_writer::MultiDatabase;

/// Whether an adapter erase key already settled before any wake or head check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseRecall {
    /// No prior attempt has claimed this key.
    Fresh,
    /// A matching attempt already claimed this key but has not recorded a settled reply yet.
    InFlight,
    /// A matching attempt already settled with this outcome.
    Settled(ErasedRows),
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

/// A settled adapter erase outcome, recorded create-only beside the selector claim so an exact retry recalls it before
/// any wake or head check, storing only request-order indices for unmatched keys and never erased ids.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct SettledErase {
    basis: Basis,
    system_time: Timestamp,
    erase_by: Timestamp,
    resolved: u64,
    unmatched_indices: Vec<u32>,
    frame_digest: Option<[u8; 32]>,
    scope: Vec<uuid::Uuid>,
    inflight_micros: u64,
    seal: Option<Vec<u8>>,
    nothing_committed: bool,
}

impl SettledErase {
    fn from_outcome(requested: &[EraseKey], outcome: &ErasedRows) -> Self {
        let mut unmatched_indices = Vec::new();
        let mut cursor = 0;
        for unmatched in &outcome.unmatched {
            if let Some(offset) = requested[cursor..].iter().position(|key| key == unmatched) {
                let index = cursor + offset;
                unmatched_indices.push(index as u32);
                cursor = index + 1;
            }
        }
        let (seal, nothing_committed) = match &outcome.seal {
            EraseSeal::NothingCommitted => (None, true),
            EraseSeal::Exact(seal) => (seal.bytes(), false),
            EraseSeal::Unavailable => (None, false),
        };
        Self {
            basis: outcome.basis,
            system_time: outcome.system_time,
            erase_by: outcome.erase_by,
            resolved: outcome.resolved,
            unmatched_indices,
            frame_digest: outcome.frame_digest,
            scope: outcome.scope.clone(),
            inflight_micros: u64::try_from(outcome.inflight.as_micros()).unwrap_or(u64::MAX),
            seal,
            nothing_committed,
        }
    }

    fn into_outcome(self, requested: &[EraseKey]) -> Result<ErasedRows> {
        let unmatched = self.unmatched_indices.into_iter().map(|index| {
            requested.get(index as usize).cloned()
                .ok_or_else(|| Anomaly::fault("rtdb/erase-settled", "An erase's settled unmatched index is out of range"))
        }).collect::<Result<Vec<_>>>()?;
        let seal = if self.nothing_committed {
            EraseSeal::NothingCommitted
        } else if let Some(bytes) = self.seal {
            rtdb_log::writer_seal::WriterSeal::decode(&bytes).map(EraseSeal::Exact)
                .ok_or_else(|| Anomaly::fault("rtdb/erase-settled", "An erase's settled seal does not decode"))?
        } else {
            EraseSeal::Unavailable
        };
        Ok(ErasedRows {
            basis: self.basis,
            system_time: self.system_time,
            erase_by: self.erase_by,
            resolved: self.resolved,
            unmatched,
            frame_digest: self.frame_digest,
            scope: self.scope,
            inflight: std::time::Duration::from_micros(self.inflight_micros),
            seal,
        })
    }
}

/// Recalls a settled adapter erase outcome under `request`'s key and exact retry digest without waking `database`.
pub async fn recall_settled(
    store: &dyn rtdb_unit_store::ObjectStore, domain: &str, database: uuid::Uuid, request: &EraseRows,
) -> Result<EraseRecall> {
    let Some(recorded_digest) = super::erase_progress::selector(store, domain, database, &request.key).await? else {
        return Ok(EraseRecall::Fresh);
    };
    if recorded_digest != request.selector_digest() {
        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-key", "The key belongs to an erase of other rows"));
    }
    let Some(bytes) = super::erase_progress::settled(store, domain, database, &request.key).await? else {
        return Ok(EraseRecall::InFlight);
    };
    let settled: SettledErase = ciborium::from_reader(bytes.as_ref())
        .map_err(|error| Anomaly::fault("rtdb/erase-settled", error.to_string()))?;
    let requested = match &request.selector {
        EraseSelector::Keys(keys) => keys.as_slice(),
        EraseSelector::Predicate(_) => &[],
    };
    Ok(EraseRecall::Settled(settled.into_outcome(requested)?))
}

#[async_trait::async_trait]
trait EraseTarget: Send {
    async fn refresh_head(&mut self) -> Result<HeadState>;
    async fn head(&mut self) -> Result<HeadState>;
    async fn tx_status(&mut self, key: &[u8]) -> Result<rtdb_tx::transact::Receipt>;
    async fn check_expected_head(&mut self, expected: Option<ExpectedHead>) -> Result<()>;
    async fn committed_since(&mut self, key: &[u8], from: u64) -> Result<Option<bool>>;
    async fn erase_publication(&mut self) -> Result<Publication>;
    async fn seal_predicate(&mut self, key: &[u8], predicate: &ErasePredicate) -> Result<()>;
    async fn submit_erasure(&mut self, request: ErasureRequest) -> Result<rtdb_tx::transact::Receipt>;
    async fn adapter_frame_digest(&mut self, position: u64) -> Result<[u8; 32]>;
    async fn exact_seal(&mut self, position: u64) -> Result<Option<rtdb_log::writer_seal::WriterSeal>>;
}

#[async_trait::async_trait]
impl EraseTarget for &WriterHandle {
    async fn refresh_head(&mut self) -> Result<HeadState> {
        (*self).replayed_head().await
    }

    async fn head(&mut self) -> Result<HeadState> {
        (*self).applied_head().await
    }

    async fn tx_status(&mut self, key: &[u8]) -> Result<rtdb_tx::transact::Receipt> {
        (*self).tx_status(key).await
    }

    async fn check_expected_head(&mut self, expected: Option<ExpectedHead>) -> Result<()> {
        (*self).check_expected_head(expected).await
    }

    async fn committed_since(&mut self, key: &[u8], from: u64) -> Result<Option<bool>> {
        (*self).committed_since(key, from).await
    }

    async fn erase_publication(&mut self) -> Result<Publication> {
        (*self).erase_publication().await
    }

    async fn seal_predicate(&mut self, key: &[u8], predicate: &ErasePredicate) -> Result<()> {
        (*self).seal_predicate(key, predicate).await
    }

    async fn submit_erasure(&mut self, request: ErasureRequest) -> Result<rtdb_tx::transact::Receipt> {
        (*self).submit_erasure(request).await
    }

    async fn adapter_frame_digest(&mut self, position: u64) -> Result<[u8; 32]> {
        (*self).adapter_frame_digest(position).await
    }

    async fn exact_seal(&mut self, position: u64) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        (*self).exact_seal(position).await
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl EraseTarget for &mut MultiDatabase {
    async fn refresh_head(&mut self) -> Result<HeadState> {
        self.refresh().await?;
        Ok(MultiDatabase::head(self))
    }

    async fn head(&mut self) -> Result<HeadState> {
        Ok(MultiDatabase::head(self))
    }

    async fn tx_status(&mut self, key: &[u8]) -> Result<rtdb_tx::transact::Receipt> {
        self.writes().tx_status(key).await
    }

    async fn check_expected_head(&mut self, expected: Option<ExpectedHead>) -> Result<()> {
        self.erasure().check_expected_head(expected).await
    }

    async fn committed_since(&mut self, key: &[u8], from: u64) -> Result<Option<bool>> {
        self.erasure().committed_since(key, from).await
    }

    async fn erase_publication(&mut self) -> Result<Publication> {
        Ok(self.erasure().erase_publication())
    }

    async fn seal_predicate(&mut self, key: &[u8], predicate: &ErasePredicate) -> Result<()> {
        self.erasure().seal_predicate(key, predicate).await
    }

    async fn submit_erasure(&mut self, request: ErasureRequest) -> Result<rtdb_tx::transact::Receipt> {
        self.writes().apply_erasure(&request).await
    }

    async fn adapter_frame_digest(&mut self, position: u64) -> Result<[u8; 32]> {
        self.write_view().adapter_frame_digest(position).await
    }

    async fn exact_seal(&mut self, position: u64) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.write_view().exact_seal(position).await
    }
}

/// Erases every version of the selected rows at or before the erase's admission time, here and, through its erase
/// job, in the databases forked from this one.
/// Runs outside the writer actor and submits its ordered erase through [`WriterHandle::submit_erasure`].
/// A table dropped since keeps its history readable as of a cut before the drop, so it is erased like any other.
/// Refuses `UNKNOWN_TABLE` for a table never defined, `NOT_ERASABLE` for one not declared erasable,
/// `ERASE_FAMILY_FORBIDDEN` for a family erase from a database that is not its lineage root, `Overloaded{erase}`
/// while more than [`MultiOptions::erase_backlog`](crate::erasure_writer::MultiOptions) of this database's erases wait for their
/// erase job, `Overloaded{UnpublishedBytes}` for a predicate whose ranges hold more than [`PREDICATE_READ_BYTES`].
/// A predicate that names no row here, from a database with a fork child, still records an erase naming only its
/// scope, which each descendant resolves against its own rows.
pub async fn erase_rows(writer: &WriterHandle, request: EraseRows) -> Result<ErasedRows> {
    let site = writer.erase_site().await?;
    AdapterErase { target: writer, site }.erase_rows(request).await
}

#[cfg(test)]
pub(crate) async fn erase_rows_direct(db: &mut MultiDatabase, request: EraseRows) -> Result<ErasedRows> {
    let site = db.erasure().erase_site();
    AdapterErase { target: db, site }.erase_rows(request).await
}

/// One adapter erase over the writer handle of the database it erases in, and what it reads of that database.
struct AdapterErase<T> {
    target: T,
    site: EraseSite,
}

impl<T: EraseTarget> AdapterErase<T> {
    async fn erase_rows(&mut self, request: EraseRows) -> Result<ErasedRows> {
        let digest = request.selector_digest();
        if let EraseRecall::Settled(outcome) =
            recall_settled(self.site.store.as_ref(), &self.site.domain, self.site.database, &request).await?
        {
            return Ok(outcome);
        }
        let EraseRows { table, key, permit_digest, selector, reach, expected_head } = request;
        let head = self.target.refresh_head().await?;
        let existing_receipt = self.recorded_receipt(&key).await?;
        if existing_receipt.is_none() {
            self.target.check_expected_head(expected_head).await?;
        }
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
        if existing_receipt.is_none() {
            self.require_erase_backlog().await?;
        }
        self.record_selector(&key, digest).await?;
        let iids = head.snapshot.lineage_keys().table(&table);
        // A table placed by a column other than `_id` keys each row at the place of its locality value (SHARD-v1 §7),
        // so its rows are found by a scan, recorded by the iids they are held under, and erased with that value.
        let placed = head.snapshot.placement(&table).column().filter(|column| *column != "_id").map(str::to_owned);
        let (requested, predicate): (Vec<EraseKey>, Option<ErasePredicate>) = match &selector {
            EraseSelector::Keys(keys) => (keys.clone(), None),
            EraseSelector::Predicate(predicate) => (Vec::new(), Some(predicate.clone())),
        };
        let (selection, ids) = match self.recorded_selection(&key).await? {
            Some(selection) => (selection, None),
            None => {
                let cut = head.cut();
                let (ids, unmatched) = match selector {
                    EraseSelector::Keys(keys) => self.ids_of(&head, &table, &keys, placed.as_deref()).await?,
                    EraseSelector::Predicate(predicate) => (self.keys_in(&head, &table, &predicate, placed.as_deref()).await?, Vec::new()),
                };
                let selection = Selection {
                    resolved: ids.iter().map(|(iid, (id, _))| if placed.is_some() { *iid } else { iids.of(id) }).collect(),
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
        // A keys erase of a placed table names no row it does not hold, so one that holds none erases nothing here.
        let scope_only = resolved == 0 && (!by_keys || placed.is_some());
        if scope_only && !self.has_fork_child().await? {
            let frame_digest = self.erase_frame(&key, selection.basis.position()).await?;
            let outcome = ErasedRows {
                basis: selection.basis, system_time: selection.system_time, erase_by: selection.system_time, resolved, unmatched,
                frame_digest, scope: Vec::new(), inflight: self.site.erase_inflight.duration(), seal: EraseSeal::NothingCommitted,
            };
            self.record_settled(&key, &requested, &outcome).await?;
            return Ok(outcome);
        }
        let (receipt, fresh) = match existing_receipt {
            Some(receipt) => (receipt, false),
            None => {
                if !self.never_committed(&key).await? {
                    return Err(Anomaly::new(AnomalyCategory::NotFound, KEY_EXPIRED,
                        "An erase under this key may have committed, and its receipt is no longer retained"));
                }
                self.record_attempt(&key).await?;
                let erasure = match ids {
                    _ if scope_only => ErasureRequest::scope(key.clone(), table, Some(permit_digest), true),
                    _ if by_keys && placed.is_none() => ErasureRequest::entities(
                        key.clone(),
                        table,
                        requested.iter().flat_map(named_ids).collect::<BTreeSet<_>>().into_iter().collect(),
                        Some(permit_digest),
                        true,
                    ),
                    ids => {
                        let ids = match ids {
                            Some(ids) => ids,
                            None => self.ids_at(&head, &table, &selection.resolved, placed.as_deref()).await?,
                        };
                        match placed {
                            None => ErasureRequest::entities(
                                key.clone(),
                                table,
                                ids.into_values().map(|(id, _)| id).collect(),
                                Some(permit_digest),
                                true,
                            ),
                            Some(_) => ErasureRequest::placed(
                                key.clone(),
                                table.clone(),
                                placed_rows(&table, ids)?,
                                Some(permit_digest),
                                true,
                            ),
                        }
                    }
                };
                if let Some(predicate) = &predicate {
                    self.target.seal_predicate(&key, predicate).await?;
                }
                (self.target.submit_erasure(erasure).await?, true)
            }
        };
        let outcome = self.erased(&key, receipt, resolved, unmatched, fresh).await?;
        self.record_settled(&key, &requested, &outcome).await?;
        Ok(outcome)
    }

    /// Whether no erase under `key`, whose receipt this database no longer holds, can have committed: none answered,
    /// and none attempted, or the log holds every record since the first attempt and none of them is a transaction
    /// under `key`. A retry that cannot tell is refused [`KEY_EXPIRED`] rather than erasing twice.
    async fn never_committed(&mut self, key: &[u8]) -> Result<bool> {
        if self.recorded_frame(key).await?.is_some() { return Ok(false); }
        let Some(from) = super::erase_progress::attempt(self.site.store.as_ref(), &self.site.domain, self.site.database, key).await?
        else { return Ok(true) };
        Ok(self.target.committed_since(key, from).await? == Some(false))
    }

    /// Records the head the erase request under `key` is about to commit above, before it transacts.
    async fn record_attempt(&mut self, key: &[u8]) -> Result<()> {
        let from = self.target.head().await?.cut().basis.position();
        let publication = self.target.erase_publication().await?;
        super::erase_progress::record_attempt(publication.store.as_ref(), &self.site.domain, self.site.database, key, from)
            .await?;
        Ok(publication.keys.publish().await?)
    }

    /// The frame digest of the cut at `position` the erase request under `key` answers: the one its first answer
    /// recorded, else read from the log and recorded create-only, so that a retry answers it once the log no longer
    /// holds the frame. Refuses `rtdb.adapter/frame-unavailable` for a first answer whose frame the log no longer holds.
    async fn erase_frame(&mut self, key: &[u8], position: u64) -> Result<Option<[u8; 32]>> {
        if let Some(recorded) = self.recorded_frame(key).await? {
            return Ok(recorded);
        }
        let digest = match position {
            0 => None,
            position => Some(self.target.adapter_frame_digest(position).await?),
        };
        let publication = self.target.erase_publication().await?;
        super::erase_progress::record_frame(
            publication.store.as_ref(), &self.site.domain, self.site.database, key,
            digest.map_or_else(bytes::Bytes::new, |digest| bytes::Bytes::copy_from_slice(&digest)),
        ).await?;
        publication.keys.publish().await?;
        self.recorded_frame(key).await?
            .ok_or_else(|| Anomaly::fault("rtdb/erase-frame", "An erase's recorded frame does not read back"))
    }

    /// The frame digest the erase request under `key` answered with, where it has answered: `Some(None)` at position zero.
    async fn recorded_frame(&self, key: &[u8]) -> Result<Option<Option<[u8; 32]>>> {
        let Some(bytes) = super::erase_progress::frame(self.site.store.as_ref(), &self.site.domain, self.site.database, key).await?
        else { return Ok(None) };
        if bytes.is_empty() { return Ok(Some(None)); }
        <[u8; 32]>::try_from(bytes.as_ref()).map(|digest| Some(Some(digest)))
            .map_err(|_| Anomaly::fault("rtdb/erase-frame", "An erase's recorded frame digest is not 32 bytes"))
    }

    /// What a recorded erase's receipt reports to the adapter, with what its selector resolved to.
    async fn erased(
        &mut self, key: &[u8], receipt: rtdb_tx::transact::Receipt, resolved: u64, unmatched: Vec<EraseKey>, fresh: bool,
    ) -> Result<ErasedRows> {
        match receipt.outcome {
            Outcome::Then => {}
            Outcome::Refused { error } => return Err(error),
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "An erase recorded an outcome other than its effect")),
        }
        let erase_by = open_deadline(self.target.head().await?.meta.erase_by(receipt.basis.position()))
            .or_else(|| armed_deadline(receipt.erasure))
            .ok_or_else(|| Anomaly::fault("rtdb/erase-outcome", "A recorded erase has no legal deadline"))?;
        let frame_digest = self.erase_frame(key, receipt.basis.position()).await?;
        let seal = self.erase_seal(key, receipt.basis.position()).await?;
        if fresh && seal == EraseSeal::Unavailable {
            return Err(Anomaly::fault("rtdb.adapter/erase-unsealed", "An erase did not end its own batch, so its writer cannot seal it"));
        }
        let entry = rtdb_fold_persisted::ledger::erase_ledger::entry(self.site.store.as_ref(), &self.site.domain, self.site.database, receipt.basis.position())
            .await?;
        Ok(ErasedRows {
            basis: receipt.basis, system_time: receipt.system_time, erase_by, resolved, unmatched, frame_digest,
            scope: entry.scope(), inflight: entry.inflight()?.duration(), seal,
        })
    }

    /// The exact seal the erase request under `key`, committed at `position`, answers: the one its first answer kept,
    /// else the seal of the batch holding it (`WriteView::exact_seal`), kept create-only before it is answered.
    async fn erase_seal(&mut self, key: &[u8], position: u64) -> Result<EraseSeal> {
        let store = self.site.store.as_ref();
        let (domain, database) = (&self.site.domain, self.site.database);
        if let Some(kept) = super::erase_progress::seal(store, domain, database, key).await? {
            return rtdb_log::writer_seal::WriterSeal::decode(&kept).map(EraseSeal::Exact)
                .ok_or_else(|| Anomaly::fault("rtdb/erase-seal", "An erase's kept seal does not decode"));
        }
        let Some(bytes) = self.target.exact_seal(position).await?.and_then(|seal| seal.bytes()) else {
            return Ok(EraseSeal::Unavailable);
        };
        let publication = self.target.erase_publication().await?;
        super::erase_progress::record_seal(publication.store.as_ref(), domain, database, key, bytes::Bytes::from(bytes)).await?;
        publication.keys.publish().await?;
        let kept = super::erase_progress::seal(store, domain, database, key).await?
            .ok_or_else(|| Anomaly::fault("rtdb/erase-seal", "An erase's kept seal does not read back"))?;
        rtdb_log::writer_seal::WriterSeal::decode(&kept).map(EraseSeal::Exact)
            .ok_or_else(|| Anomaly::fault("rtdb/erase-seal", "An erase's kept seal does not decode"))
    }
}

impl<T: EraseTarget> AdapterErase<T> {
    /// Refuses `Overloaded{erase}` once this database's erase ledger holds more than `erase_backlog` entries its erase
    /// job has not yet covered this database for. A pass covers a ledger's entries in position order, so counting from
    /// the newest stops at the first covered one, after at most `erase_backlog + 2` coverage reads.
    async fn require_erase_backlog(&self) -> Result<()> {
        let store = self.site.store.as_ref();
        let (domain, database) = (self.site.domain.as_str(), self.site.database);
        let mut waiting = 0;
        for position in rtdb_fold_persisted::ledger::erase_ledger::listed(store, domain, database).await?.into_iter().rev() {
            if super::erase_progress::covered(store, domain, database, position).await?.contains_key(&database) {
                break;
            }
            waiting += 1;
            if waiting > self.site.erase_backlog {
                return Err(Anomaly::new(AnomalyCategory::Busy, rtdb_fold_persisted::ledger::erase_ledger::OVERLOADED_ERASE,
                    format!("{waiting} erases wait for their erase job, above the backlog of {}", self.site.erase_backlog)));
            }
        }
        Ok(())
    }
}

impl<T: EraseTarget> AdapterErase<T> {
    async fn has_fork_child(&self) -> Result<bool> {
        Ok(rtdb_unit_store::crypt::lineage::lineage(self.site.store.as_ref(), self.site.database).await?.has_live_children())
    }
}

impl<T: EraseTarget> AdapterErase<T> {
    /// Whether this database holds its lineage family's root authority: it has no ancestor, or every ancestor it has
    /// was declared lost and succeeded, through the losses, by this database.
    async fn is_lineage_root(&self, meta: &rtdb_fold_persisted::meta::FoldMeta) -> Result<bool> {
        let ancestors: Vec<uuid::Uuid> = meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        if ancestors.is_empty() { return Ok(true); }
        let lost = rtdb_unit_store::crypt::lineage::loss_links(self.site.store.as_ref(), ancestors.iter().copied()).await?;
        let mut successor = self.site.database;
        for ancestor in ancestors {
            if !lost.contains(&(ancestor, successor)) { return Ok(false); }
            successor = ancestor;
        }
        Ok(true)
    }

    /// Records the request digest under the erase's `key`, refusing `rtdb/idempotency-key` where the
    /// key already records another: its receipt, or the erase still in flight under it, is another request's.
    async fn record_selector(&mut self, key: &[u8], digest: [u8; 32]) -> Result<()> {
        let publication = self.target.erase_publication().await?;
        super::erase_progress::claim_selector(
            publication.store.as_ref(), &self.site.domain, self.site.database, key, digest,
        ).await?;
        Ok(publication.keys.publish().await?)
    }

    async fn record_settled(&mut self, key: &[u8], requested: &[EraseKey], outcome: &ErasedRows) -> Result<()> {
        let mut bytes = Vec::new();
        ciborium::into_writer(&SettledErase::from_outcome(requested, outcome), &mut bytes)
            .map_err(|error| Anomaly::fault("rtdb/erase-settled", error.to_string()))?;
        let publication = self.target.erase_publication().await?;
        super::erase_progress::record_settled(
            publication.store.as_ref(), &self.site.domain, self.site.database, key, bytes.into(),
        ).await?;
        Ok(publication.keys.publish().await?)
    }

    /// What the erase request under `key` resolved to, where a first attempt recorded it.
    async fn recorded_selection(&self, key: &[u8]) -> Result<Option<Selection>> {
        super::erase_progress::selection(self.site.store.as_ref(), &self.site.domain, self.site.database, key).await?
            .map(|bytes| ciborium::from_reader(bytes.as_ref()).map_err(|error| Anomaly::fault("rtdb/erase-selection", error.to_string())))
            .transpose()
    }

    /// Records `selection` under `key` create-only, and answers the one recorded: a racing attempt's, where it won.
    async fn record_selection(&mut self, key: &[u8], selection: &Selection) -> Result<Selection> {
        let mut bytes = Vec::new();
        ciborium::into_writer(selection, &mut bytes).map_err(|error| Anomaly::fault("rtdb/erase-selection", error.to_string()))?;
        let publication = self.target.erase_publication().await?;
        super::erase_progress::record_selection(publication.store.as_ref(), &self.site.domain, self.site.database, key, bytes.into())
            .await?;
        publication.keys.publish().await?;
        self.recorded_selection(key).await?
            .ok_or_else(|| Anomaly::fault("rtdb/erase-selection", "An erase's recorded selection does not read back"))
    }

    /// The receipt recorded under `key`, or `None` while none is.
    async fn recorded_receipt(&mut self, key: &[u8]) -> Result<Option<rtdb_tx::transact::Receipt>> {
        match self.target.tx_status(key).await {
            Ok(receipt) => Ok(Some(receipt)),
            Err(error) if error.code == "rtdb/unknown-transaction" => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// What `keys` name in `table`: the entities this database holds under them, by the iid each is held under, put at
    /// any system or valid time, deleted ones and those only a historical file holds included, and the keys under which
    /// it holds none, in request order.
    /// An adapter key names the entities whose binary or string id it spells; a typed id names its own entity.
    /// A table placed by the column `placed` keys its rows by their locality value as well, so they are found by a
    /// scan of every `_id` it holds, each with its locality value; any other table's by a point read of each id's iid.
    async fn ids_of(&self, head: &HeadState, table: &TableRef, keys: &[EraseKey], placed: Option<&str>) -> Result<(Located, Vec<EraseKey>)> {
        let iids = head.snapshot.lineage_keys().table(table);
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let held = match placed {
            None => {
                let points: BTreeSet<Iid> = keys.iter().flat_map(named_ids).map(|id| iids.of(&id)).collect();
                rtdb_fold_persisted::persisted::located_entities_ever(head, &self.site.buffers, table, None, None, &points, &mut admission).await?
            }
            Some(column) => {
                let named: BTreeSet<EntityId> = keys.iter().flat_map(named_ids).collect();
                let matches = |id: &EntityId| named.contains(id);
                rtdb_fold_persisted::persisted::located_entities_ever(
                    head, &self.site.buffers, table, Some(column), Some(&matches), &BTreeSet::new(), &mut admission,
                ).await?
            }
        };
        let held_ids: BTreeSet<&EntityId> = held.values().map(|(id, _)| id).collect();
        let unmatched = keys.iter()
            .filter(|key| !named_ids(key).iter().any(|id| match placed {
                None => held.contains_key(&iids.of(id)),
                Some(_) => held_ids.contains(id),
            }))
            .cloned().collect();
        Ok((held, unmatched))
    }

    /// The entities `iids` name in `table`, read from the rows they were put with, each with its value of the column
    /// `placed` where its table is placed by one: a retry recovers what its first attempt resolved without the record
    /// holding an id.
    async fn ids_at(&self, head: &HeadState, table: &TableRef, iids: &BTreeSet<Iid>, placed: Option<&str>) -> Result<Located> {
        let reads: BTreeSet<ReadKey> = iids.iter().map(|iid| ReadKey::Point { table: table.clone(), iid: *iid }).collect();
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let read = rtdb_fold_persisted::persisted::prefetch(head, &self.site.buffers, &reads, head.cut(), &mut admission).await?;
        iids.iter().map(|iid| Ok((*iid, located_entity(read.point(table, *iid)?, placed)?))).collect()
    }

    /// The entities `predicate` holds, by the iid each is held under: each whose `_id` it matches in some version at or
    /// below the latest cut, at any system or valid time, deleted ones and those only a historical file holds included,
    /// each with its value of the column `placed` where its table is placed by one.
    async fn keys_in(&self, head: &HeadState, table: &TableRef, predicate: &ErasePredicate, placed: Option<&str>) -> Result<Located> {
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let matches = |id: &EntityId| predicate.matches(id);
        rtdb_fold_persisted::persisted::located_entities_ever(
            head, &self.site.buffers, table, placed, Some(&matches), &BTreeSet::new(), &mut admission,
        ).await
    }
}

/// The entities an erase resolved to, by the iid each is held under, each with its locality value where its table is
/// placed by a column other than `_id`.
type Located = BTreeMap<Iid, (EntityId, Option<EntityId>)>;

/// The rows of a table placed by a column other than `_id` that `located` names, each with the locality value that
/// places it, which every put to such a table carries.
fn placed_rows(table: &TableRef, located: Located) -> Result<Vec<PlacedEraseRow>> {
    located.into_values().map(|(id, locality)| {
        let locality = locality.ok_or_else(|| Anomaly::fault(rtdb_value::id::PLACEMENT_LOCALITY,
            format!("A held row of {table} has no locality value")))?;
        Ok(PlacedEraseRow { id, locality })
    }).collect()
}

/// The entity an entity's `events` put, with its value of the column `placed` where one is asked for.
fn located_entity(events: &[rtdb_format::data::StoredEvent], placed: Option<&str>) -> Result<(EntityId, Option<EntityId>)> {
    let id = entity_id(events)?;
    let locality = placed.and_then(|column| events.iter().find_map(|event| match &event.operation {
        StoredOperation::Put(cells) => cells.get(column)?.owned_entity_id().ok(),
        _ => None,
    }));
    Ok((id, locality))
}

/// The id an entity's `events` put it under, of whatever type: the keyed iid an erase derives is of that id, so a
/// string id read back as bytes would erase another entity.
fn entity_id(events: &[rtdb_format::data::StoredEvent]) -> Result<EntityId> {
    events.iter().find_map(|event| match &event.operation {
        StoredOperation::Put(cells) => cells.get("_id").map(rtdb_value::value::Value::owned_entity_id),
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
fn key_iid(iids: &rtdb_keys::lineage::TableIids, key: &EraseKey) -> Iid {
    match key {
        EraseKey::Bytes(bytes) => iids.of(&EntityId::Binary(bytes.clone())),
        EraseKey::Id(id) => iids.of(id),
    }
}

#[cfg(test)]
pub(crate) async fn record_attempt(db: &mut MultiDatabase, key: &[u8]) -> Result<()> {
    let site = db.erasure().erase_site();
    AdapterErase { target: db, site }.record_attempt(key).await
}

#[cfg(test)]
pub(crate) async fn never_committed(db: &mut MultiDatabase, key: &[u8]) -> Result<bool> {
    let site = db.erasure().erase_site();
    AdapterErase { target: db, site }.never_committed(key).await
}
