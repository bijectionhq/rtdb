//! A database's side of an erase by predicate (rtdb-multi `PredicateEraseReachesDescendants`): the issuer seals its
//! predicate under the erase's own key, and every database of its scope resolves an ancestor's predicate at its head.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_unit_store::crypt::{ErasePredicateKeys, PredicateVault};
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}}, rtdb_fold_core::erasure::ErasePredicate};
use uuid::Uuid;

use super::{erasure::ErasureView, flush::Publications};
use rtdb_fold_persisted::ledger::erase_ledger;
use rtdb_fold_core::erasure::predicate::{Resolver, key_id, request_digest};

/// The most bytes a predicate's resolve reads at the latest cut; a predicate over more is refused
/// `Overloaded{UnpublishedBytes}`, and its caller erases the rows by keys in smaller ranges.
pub const PREDICATE_READ_BYTES: u64 = 64 << 20;

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erase-predicate", error.to_string())
}

/// The issuer's vault for its erases' predicate keys, read through `keys` by any database of its fork family.
fn vault(issuer: Uuid, keys: &Arc<dyn ErasePredicateKeys>) -> PredicateVault {
    PredicateVault::new(issuer, Arc::clone(keys))
}

/// The entities of `table` whose id `predicate` holds in some version at or below `head`'s cut, every system and valid
/// time and every inherited file included, by keyed iid.
pub(crate) async fn resolve_at(head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef, predicate: &ErasePredicate) -> Result<BTreeSet<Iid>> {
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: PREDICATE_READ_BYTES, l0_files_per_table: u32::MAX })?
        .admit(0, 0)?;
    Ok(rtdb_fold_persisted::persisted::entities_ever(head, buffers, table, Some(predicate), &BTreeSet::new(), &mut admission).await?.into_keys().collect())
}

impl ErasureView<'_> {
    /// Seals `predicate` under the predicate key of this database's erase request under `key`, created on first use,
    /// and records it create-only beside the request's selection.
    pub async fn seal_predicate(&self, key: &[u8], predicate: &ErasePredicate) -> Result<()> {
        let (issuer, request) = (self.database.options.database, request_digest(key));
        let store = self.database.store.as_ref();
        if erase_ledger::sealed_predicate(store, &self.database.options.domain, issuer, request).await?.is_some() {
            return Ok(());
        }
        let vault = vault(issuer, &self.database.options.predicate_keys);
        let group = key_id(issuer, request);
        vault.create(group).await?;
        let mut plain = zeroize::Zeroizing::new(Vec::new());
        ciborium::into_writer(predicate, &mut *plain).map_err(corrupt)?;
        let sealed = vault.seal(group, request, &plain).await?;
        let publication = self.database.flush_read().publications().publication();
        erase_ledger::record_predicate(publication.store.as_ref(), &self.database.options.domain, issuer, request, sealed.into()).await?;
        Ok(publication.keys.publish().await?)
    }

    /// How this database resolves an ancestor's predicate at its committed head: as its writer where it holds one.
    pub(super) fn predicate_resolver(&self) -> Option<HeadPredicates> {
        let head = self.database.seat.health.prefix()?.transactions.head().clone();
        Some(HeadPredicates {
            head,
            buffers: Arc::clone(&self.database.buffers),
            predicate_keys: Arc::clone(&self.database.options.predicate_keys),
            writer: self.database.write_state.writer.is_some().then(|| self.database.flush_read().publications()),
            domain: self.database.options.domain.clone(),
            database: self.database.options.database,
            incidents: Arc::clone(self.database.options.domain_storage.incidents()),
        })
    }
}

/// Passive: one database's resolution of its ancestors' predicates at one head, recorded through `writer` where it is
/// the database's writer.
pub(crate) struct HeadPredicates {
    head: HeadState,
    buffers: Arc<BufferPool>,
    predicate_keys: Arc<dyn ErasePredicateKeys>,
    writer: Option<Publications>,
    domain: String,
    database: Uuid,
    incidents: Arc<rtdb_observe::reclaim::ReclaimIncidents>,
}

#[async_trait::async_trait]
impl erase_ledger::PredicateResolver for HeadPredicates {
    fn writer(&self) -> bool { self.writer.is_some() }

    fn record_predicate_spent(&self) {
        self.incidents.record_predicate_spent();
    }

    async fn open(&self, issuer: Uuid, request: [u8; 32], sealed: &[u8]) -> Result<Option<ErasePredicate>> {
        let (vault, group) = (vault(issuer, &self.predicate_keys), key_id(issuer, request));
        if vault.destroyed(group).await? { return Ok(None); }
        let plain = vault.open(group, request, sealed).await?;
        ciborium::from_reader(plain.as_slice()).map(Some).map_err(corrupt)
    }

    async fn resolve(&self, table: &TableRef, predicate: &ErasePredicate) -> Result<BTreeSet<Iid>> {
        resolve_at(&self.head, &self.buffers, table, predicate).await
    }

    async fn record(&self, issuer: Uuid, position: u64, iids: &BTreeSet<Iid>) -> Result<()> {
        let Some(publications) = &self.writer else { return Ok(()) };
        let publication = publications.publication();
        erase_ledger::record_resolution(publication.store.as_ref(), &self.domain, issuer, position, self.database, Resolver::Writer, iids)
            .await?;
        Ok(publication.keys.publish().await?)
    }
}
