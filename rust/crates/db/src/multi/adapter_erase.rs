//! The adapter's erase action: the one entry point a route calls, over this database's ordinary erase.
//!
//! The erase is an ordinary `Erase` transaction under the request's key, so an identical retry returns the original
//! receipt and a different request under the same key is refused. Its descendants read it through the issuer's erase
//! ledger, as they read any other erase. The permit digest rides in the erase record for audit and is never judged.
//!
//! A family erase is an erase by the lineage root: its descendants are the whole family, so the root's erase job
//! reaches ancestors' siblings and their descendants with no scope of its own.
//! A predicate resolves to the keys its ranges hold at the latest cut, and a retry under a key that already has a
//! receipt answers with that receipt rather than resolving again, since the erase it recorded hides what it resolved.
//! The digest of each request's selector is recorded under its key before the erase is, so a retry naming another
//! predicate, or keys, under that key is refused as a conflict rather than answered with the receipt.

use std::collections::BTreeSet;

use rtdb_format::data::StoredOperation;
use rtdb_index::{catalog::{Limits, UnannouncedBudget}, fold_meta::EraseBy, store::StoreReads as _};
use rtdb_query::ReadKey;
use rtdb_tx::transact::{Erasure, Op, Outcome, Transact, Window};
use rtdb_types::{
    Anomaly, AnomalyCategory, ERASE_FAMILY_FORBIDDEN, EntityId, NOT_ERASABLE, OverloadCause, Result, TableRef, Timestamp,
    UNKNOWN_TABLE, rtdb_v1::Basis,
};

use super::MultiDatabase;

/// Which rows an erase names: entity keys, or the keys present in byte ranges at the latest cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSelector {
    Keys(Vec<Vec<u8>>),
    Predicate(Vec<(Vec<u8>, Option<Vec<u8>>)>),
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

/// A recorded erase: its own cut, at its admission time, and its legal deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasedRows {
    pub basis: Basis,
    pub system_time: Timestamp,
    pub erase_by: Timestamp,
}

impl MultiDatabase {
    /// Erases every version of the selected rows at or before the erase's admission time, here and, through its erase
    /// job, in the databases forked from this one.
    /// Refuses `UNKNOWN_TABLE` for a table not defined at the head, `NOT_ERASABLE` for one not declared erasable,
    /// `ERASE_FAMILY_FORBIDDEN` for a family erase from a database that is not its lineage root, `Overloaded{erase}`
    /// while more than [`MultiOptions::erase_backlog`](crate::MultiOptions) of this database's erases wait for their
    /// erase job, and `Overloaded{UnannouncedBytes}` for a predicate whose ranges hold more than
    /// [`PREDICATE_READ_BYTES`] at the latest cut.
    pub async fn erase_rows(&mut self, request: EraseRows) -> Result<ErasedRows> {
        let EraseRows { table, key, permit_digest, selector, reach } = request;
        self.refresh().await?;
        let head = self.head();
        if reach == EraseReach::Family && !self.is_lineage_root(&head.meta).await? {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, ERASE_FAMILY_FORBIDDEN,
                "Only the lineage root may erase across its family"));
        }
        let erasable = match head.meta.definition(&table, head.meta.head().basis) {
            Some(definition) if !definition.dropped => definition.erasable,
            None if head.snapshot.tables().contains(&table) => false,
            _ => return Err(Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_TABLE, format!("The table {table} is not defined"))),
        };
        if !erasable {
            return Err(Anomaly::incorrect(NOT_ERASABLE, format!("The table {table} is not declared erasable")));
        }
        self.require_erase_backlog().await?;
        self.record_selector(&key, &table, &selector).await?;
        let ids = match selector {
            EraseSelector::Keys(keys) => keys.into_iter().map(EntityId::Binary).collect(),
            EraseSelector::Predicate(ranges) => match self.recorded_receipt(&key).await? {
                Some(receipt) => return self.erased(receipt),
                None => self.keys_in(&table, ranges).await?,
            },
        };
        let receipt = self.transact(&Transact {
            key,
            require: vec![],
            window: Window::default(),
            guards: vec![],
            ops: vec![Op::Erase { table, ids, permit_digest: Some(permit_digest) }],
            otherwise: vec![],
            requires: vec![],
            custody_request_digest: None,
            request_memory: None,
        }).await?;
        self.erased(receipt)
    }

    /// What a recorded erase's receipt reports to the adapter.
    fn erased(&self, receipt: rtdb_tx::transact::Receipt) -> Result<ErasedRows> {
        match receipt.outcome {
            Outcome::Then => {}
            Outcome::Refused { error } => return Err(error),
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "An erase recorded an outcome other than its effect")),
        }
        let erase_by = match (self.head().meta.erase_by(receipt.basis.position()), receipt.erasure) {
            (EraseBy::Due(deadline), _) | (_, Some(Erasure::Armed { unreadable_by: deadline })) => deadline,
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "A recorded erase has no legal deadline")),
        };
        Ok(ErasedRows { basis: receipt.basis, system_time: receipt.system_time, erase_by })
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
            if crate::domain::erase_ledger::covered(store, domain, database, position).await?.contains_key(&database) {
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

/// The most bytes a predicate's resolve reads at the latest cut; a predicate over more is refused
/// `Overloaded{UnannouncedBytes}`, and its caller erases the rows by keys in smaller ranges.
pub const PREDICATE_READ_BYTES: u64 = 64 << 20;

impl MultiDatabase {
    /// Whether this database holds its lineage family's root authority: it has no ancestor, or every ancestor it has
    /// was declared lost and succeeded, through the losses, by this database.
    async fn is_lineage_root(&self, meta: &rtdb_index::fold_meta::FoldMeta) -> Result<bool> {
        let ancestors: Vec<uuid::Uuid> = meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.incarnation)).collect();
        if ancestors.is_empty() { return Ok(true); }
        let lost = crate::domain::lost_links(self.store.as_ref(), ancestors.iter().copied()).await?;
        let mut successor = self.options.database;
        for ancestor in ancestors {
            if lost.get(&ancestor) != Some(&successor) { return Ok(false); }
            successor = ancestor;
        }
        Ok(true)
    }

    /// Records the digest of `selector` over `table` under the erase's `key`, refusing `rtdb/idempotency-key` where the
    /// key already records another: its receipt, or the erase still in flight under it, is another request's.
    async fn record_selector(&self, key: &[u8], table: &TableRef, selector: &EraseSelector) -> Result<()> {
        let digest = crate::domain::tags::hex(&selector_digest(table, selector));
        let prefix = crate::domain::erase_ledger::selector_prefix(&self.options.domain, self.options.database, key);
        let prefix_key = rtdb_store::ObjectKey::new(prefix.clone())?;
        for recorded in self.store.list(Some(&prefix_key)).await? {
            if recorded.key.as_str().rsplit('/').next() != Some(digest.as_str()) {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-key",
                    "The key belongs to an erase of other rows"));
            }
        }
        let own = rtdb_store::ObjectKey::new(format!("{prefix}/{digest}"))?;
        match self.store.put(&own, bytes::Bytes::new()).await {
            Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// The receipt recorded under `key`, or `None` while none is.
    async fn recorded_receipt(&mut self, key: &[u8]) -> Result<Option<rtdb_tx::transact::Receipt>> {
        match self.tx_status(key).await {
            Ok(receipt) => Ok(Some(receipt)),
            Err(error) if error.code == "rtdb/unknown-transaction" => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The entity keys `ranges` hold at the latest cut: each key whose `_id` lies in a range and whose newest version
    /// visible at the cut's system time is a put.
    async fn keys_in(&self, table: &TableRef, ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>) -> Result<Vec<EntityId>> {
        let head = self.head();
        let cut = head.cut();
        let keys: BTreeSet<ReadKey> = ranges.into_iter()
            .map(|(lo, hi)| ReadKey::Range { table: table.clone(), lo, hi: hi.unwrap_or_default() })
            .collect();
        let mut admission = UnannouncedBudget::new(Limits { unannounced_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
            .admit(0, 0)?;
        let reads = rtdb_query::prefetch(&head, &self.options.buffers, &keys, cut, &mut admission).await?;
        let mut present = BTreeSet::new();
        for key in &keys {
            let ReadKey::Range { lo, hi, .. } = key else { continue };
            for (id, events) in reads.range(table, lo, hi)? {
                if present_at(events, cut.system_time) { present.insert(id.clone()); }
            }
        }
        Ok(present.into_iter().map(EntityId::Binary).collect())
    }
}

/// Whether an entity's newest-first `events` show a put at `at`.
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
            for key in keys { field(key); }
        }
        EraseSelector::Predicate(ranges) => {
            field(b"predicate");
            for (start, end) in ranges {
                field(start);
                match end {
                    Some(end) => { field(b"to"); field(end); }
                    None => field(b"open"),
                }
            }
        }
    }
    hash.finalize().into()
}

fn present_at(events: &[rtdb_format::data::StoredEvent], at: Timestamp) -> bool {
    if events.iter().any(|event| matches!(event.operation, StoredOperation::Erase)) { return false; }
    events.iter().find(|event| event.valid_time.contains(at))
        .is_some_and(|event| matches!(event.operation, StoredOperation::Put(_)))
}
