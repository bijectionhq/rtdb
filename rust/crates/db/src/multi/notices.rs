//! Erasure notices (DEC-E11). No log crosses incarnations, so an erase reaches the fork descendants that copied the
//! erased rows through storage: the eraser's holder writes a create-only notice of the rows, sealed under its current
//! generation, before the rotation that starts the erasure deadline; each descendant's holder applies every notice of
//! each ancestor written after their lineages diverged as an erase of its own, which taints its copies of the rows for
//! the merge to drop.
//!
//! Each incarnation's fold keeps, per ancestor, the position of the last notice it applied. A child starts its parent's
//! cursor at the fork position, so an erase the parent committed before the fork, already in the copy, is not applied
//! again, and inherits the parent's cursors for the older ancestors.

use bytes::Bytes;
use rtdb_format::journal::Record;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_tx::transact::{Op, Transact, Window};
use rtdb_index::fold_meta::EraseBy;
use rtdb_types::{Anomaly, EntityId, Result, TableRef, Timestamp, kernel::Pos};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::MultiDatabase;

/// The tables an erase removed subjects from, each with how many pages of them the notice holds, and the erase's legal
/// deadline, which no descendant applying the notice may extend.
#[derive(Serialize, Deserialize)]
struct Notice {
    tables: Vec<(TableRef, u32)>,
    erase_by: Timestamp,
}

/// Up to [`NOTICE_PAGE_SUBJECTS`] of one table's erased subjects, ascending by IID, every IID above the page before.
#[derive(Serialize, Deserialize)]
struct NoticePage {
    ids: Vec<EntityId>,
}

/// The subjects one notice page holds, which bounds what a merge holds of each erase it masks.
pub(crate) const NOTICE_PAGE_SUBJECTS: usize = 4096;

/// The directory of `ancestor`'s erasure notices in `domain`.
pub(crate) fn notices(domain: &str, ancestor: Uuid) -> String {
    format!("data/{domain}/erasures/{}", ancestor.simple())
}

/// A notice is named by its position and the generation that seals it, so a listing tells which generation each
/// needs without opening it.
fn notice(domain: &str, ancestor: Uuid, position: u64, generation: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}.{generation:016x}", notices(domain, ancestor)))?)
}

/// Page `page` of the subjects the notice removed from its `table`th table. Pages live outside the notice directory,
/// so that a listing of it names only notices.
fn notice_page(domain: &str, ancestor: Uuid, position: u64, generation: u64, table: usize, page: u32) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/erasures/pages/{}/{position:016x}.{generation:016x}/{table:08x}.{page:08x}", ancestor.simple()))?)
}

/// The header of `ancestor`'s notice at `position`, or `None` once the generation sealing it is destroyed.
async fn read_notice(store: &dyn ObjectStore, domain: &str, ancestor: Uuid, position: u64, generation: u64) -> Result<Option<Notice>> {
    match store.get(&notice(domain, ancestor, position, generation)?).await {
        Ok(bytes) => Ok(Some(ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?)),
        Err(rtdb_storage::Error::UnitErased { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn read_page(
    store: &dyn ObjectStore, domain: &str, ancestor: Uuid, position: u64, generation: u64, table: usize, page: u32,
) -> Result<Vec<EntityId>> {
    let bytes = store.get(&notice_page(domain, ancestor, position, generation, table, page)?).await?;
    let NoticePage { ids } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    Ok(ids)
}

/// `ancestor`'s notices in `domain`, by `(position, sealing generation)`, in position order.
pub(crate) async fn listed(store: &dyn ObjectStore, domain: &str, ancestor: Uuid) -> Result<Vec<(u64, u64)>> {
    let mut listed: Vec<(u64, u64)> = store.list(Some(&ObjectKey::new(notices(domain, ancestor))?)).await?.into_iter()
        .filter_map(|object| {
            let (position, generation) = object.key.as_str().rsplit('/').next()?.split_once('.')?;
            Some((u64::from_str_radix(position, 16).ok()?, u64::from_str_radix(generation, 16).ok()?))
        })
        .collect();
    listed.sort_unstable();
    Ok(listed)
}

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erasure-notice", error.to_string())
}

/// The ordered erase source of one incarnation: its own notices, one per erase it committed, a descendant's applied
/// ancestor erases included, then each ancestor's notices through the position its history is this incarnation's, which
/// the copied files may still hold rows of. A position names one notice across the chain: each incarnation writes its
/// notices after it forked.
pub(crate) struct NoticeErasures {
    pub(crate) store: std::sync::Arc<dyn ObjectStore>,
    pub(crate) domain: String,
    pub(crate) inc: Uuid,
    pub(crate) ancestors: Vec<rtdb_index::fold_meta::Ancestor>,
    /// The lineage key the incarnation and its ancestors share, under which a notice's subjects become iids.
    pub(crate) iid_key: rtdb_types::IidKey,
}

impl NoticeErasures {
    /// The incarnation whose notice the shared position `at` names.
    fn owner(&self, at: Pos) -> Uuid {
        let mut owner = self.inc;
        for ancestor in &self.ancestors {
            if at.0 > ancestor.forked_at { break; }
            owner = Uuid::from_bytes(ancestor.incarnation);
        }
        owner
    }

    /// Each incarnation of the chain, with the highest of its notice positions this incarnation shares.
    fn chain(&self) -> impl Iterator<Item = (Uuid, u64)> + '_ {
        std::iter::once((self.inc, u64::MAX))
            .chain(self.ancestors.iter().map(|ancestor| (Uuid::from_bytes(ancestor.incarnation), ancestor.forked_at)))
    }

    /// The owner, sealing generation of the notice at `at`, and the index of `table` in it.
    async fn locate(&self, table: &TableRef, at: Pos) -> Result<(Uuid, u64, usize)> {
        let owner = self.owner(at);
        let generation = listed(self.store.as_ref(), &self.domain, owner).await?.into_iter()
            .find(|(position, _)| *position == at.0).map(|(_, generation)| generation)
            .ok_or_else(|| corrupt(format!("No erasure notice at {}", at.0)))?;
        let Some(Notice { tables, .. }) = read_notice(self.store.as_ref(), &self.domain, owner, at.0, generation).await? else {
            return Err(rtdb_storage::Error::UnitErased { key: notice(&self.domain, owner, at.0, generation)?.to_string(), generation }.into());
        };
        let index = tables.iter().position(|(erased, _)| erased == table)
            .ok_or_else(|| corrupt(format!("The erasure notice at {} names no {table}", at.0)))?;
        Ok((owner, generation, index))
    }
}

#[async_trait::async_trait]
impl rtdb_maintenance::ErasedSource for NoticeErasures {
    async fn erases(&self, table: &TableRef, since: Pos, through: Pos) -> Result<Option<Vec<rtdb_maintenance::Erased>>> {
        let mut erases = Vec::new();
        for (inc, shared) in self.chain() {
            for (position, generation) in listed(self.store.as_ref(), &self.domain, inc).await? {
                if position <= since.0 || position > through.0.min(shared) { continue; }
                let Some(Notice { tables, .. }) = read_notice(self.store.as_ref(), &self.domain, inc, position, generation).await? else {
                    return Ok(None);
                };
                if let Some((_, pages)) = tables.into_iter().find(|(erased, _)| erased == table) {
                    erases.push(rtdb_maintenance::Erased { at: Pos(position), pages });
                }
            }
        }
        erases.sort_unstable_by_key(|erased| erased.at);
        Ok(Some(erases))
    }

    async fn subjects(&self, table: &TableRef, at: Pos, page: u32) -> Result<Vec<rtdb_types::Iid>> {
        let (owner, generation, index) = self.locate(table, at).await?;
        let ids = read_page(self.store.as_ref(), &self.domain, owner, at.0, generation, index, page).await?;
        let iids = self.iid_key.table(table);
        Ok(ids.iter().map(|id| iids.of(id)).collect())
    }
}

/// Why a [`DescendantWaker`] is asked to start a database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeReason {
    /// An ancestor's erasure notice awaits the database's reclaim pass.
    ErasureNotice,
}

/// The control plane's port for starting a parked database, which RTDB cannot do itself.
pub trait DescendantWaker: Send + Sync {
    fn wake(&self, inc: Uuid, reason: WakeReason);
}

impl MultiDatabase {
    /// The position of the newest erasure notice this incarnation has written under `generation`, or under any
    /// generation when `None`.
    pub(super) async fn newest_erasure_notice(&self, generation: Option<u64>) -> Result<Option<u64>> {
        Ok(listed(self.store.as_ref(), &self.options.domain, self.options.database).await?.into_iter()
            .filter(|(_, sealed)| generation.is_none_or(|generation| *sealed == generation))
            .map(|(position, _)| position)
            .max())
    }

    /// The descendants whose newest registered root has not applied this incarnation's newest notice sealed under
    /// `generation` (any generation when `None`). Destroying that generation before they apply loses their erasure sets.
    pub(super) async fn notice_laggards(&self, generation: Option<u64>) -> Result<std::collections::BTreeSet<Uuid>> {
        let Some(newest) = self.newest_erasure_notice(generation).await? else { return Ok(Default::default()) };
        let cache = super::page_cache(self.options.cache_bytes, &self.options.memory);
        crate::domain::notice_laggards(&self.store, self.options.domain_storage.lineage_secrets(), cache, self.options.database, newest).await
    }

    /// Asks the waker to start each descendant that has not applied one of this incarnation's notices, at most once
    /// per notice cadence each.
    pub(super) async fn wake_laggards(&mut self) -> Result<()> {
        let Some(waker) = self.options.waker.clone() else { return Ok(()) };
        let now = (self.clock)().0;
        let cadence = i64::try_from(self.options.notice_cadence.as_micros()).unwrap_or(i64::MAX);
        self.woken.retain(|_, at| now.saturating_sub(*at) < cadence);
        for inc in self.notice_laggards(None).await? {
            if !self.woken.contains_key(&inc) {
                waker.wake(inc, WakeReason::ErasureNotice);
                self.woken.insert(inc, now);
            }
        }
        Ok(())
    }

    /// Writes the notice of the pending erase when the holder that committed it stopped before writing it. Nothing is
    /// announced between an erase's commit and its notice, so the fold that replayed its record owes it; without the
    /// notice the erasure rewrite would witness an erase it cannot mask.
    pub(super) async fn ensure_pending_notice(&self) -> Result<()> {
        let Some(basis) = self.state().transactions.pending_erasure() else { return Ok(()) };
        // A timed erase's receipt follows its record by one position.
        let pending = [basis.position(), basis.position().saturating_sub(1)];
        let written = listed(self.store.as_ref(), &self.options.domain, self.options.database).await?;
        if written.iter().any(|(at, _)| pending.contains(at)) { return Ok(()); }
        let Some(owed) = self.state().transactions.owed_notice().filter(|owed| pending.contains(&owed.at().0)).cloned() else {
            return Err(Anomaly::fault("rtdb.multi/erasure-notice", "The pending erase owes no notice in the replayed fold"));
        };
        self.write_erasure_notice(owed.at().0, owed.erased().to_vec()).await
    }

    /// Writes the notice the erase this holder just committed at `position` owes; nothing where it erased no row.
    pub(super) async fn write_owed_notice(&self, position: u64) -> Result<()> {
        let Some(owed) = self.state().transactions.owed_notice().filter(|owed| owed.at().0 == position).cloned() else {
            return Ok(());
        };
        self.write_erasure_notice(owed.at().0, owed.erased().to_vec()).await
    }

    /// Writes the notice of the erase this incarnation committed at `position`, sealed under the current generation,
    /// which the erase's rotation retires; a retry finds the same notice.
    /// The pages go first, so that a listed notice is complete.
    pub(super) async fn write_erasure_notice(&self, position: u64, erased: Vec<(TableRef, EntityId)>) -> Result<()> {
        let EraseBy::Due(own) = self.state().transactions.head().meta.erase_by(position) else {
            return Err(corrupt(format!("The erase at {position} has no open legal deadline")));
        };
        let erase_by = self.applying_erase_by.map_or(own, |inherited| inherited.min(own));
        let (domain, inc, generation) = (&self.options.domain, self.options.database, self.state().generation);
        let sealing = self.sealing();
        let mut tables = Vec::new();
        for (index, (table, mut ids)) in by_table(erased).into_iter().enumerate() {
            let iids = self.options.iid_key.table(&table);
            ids.sort_by_key(|id| iids.of(id));
            ids.dedup_by_key(|id| iids.of(id));
            let pages = ids.chunks(NOTICE_PAGE_SUBJECTS);
            let count = u32::try_from(pages.len()).map_err(corrupt)?;
            for (page, ids) in (0..count).zip(pages) {
                let mut bytes = Vec::new();
                ciborium::into_writer(&NoticePage { ids: ids.to_vec() }, &mut bytes).map_err(corrupt)?;
                sealing.put(&notice_page(domain, inc, position, generation, index, page)?, Bytes::from(bytes)).await?;
            }
            tables.push((table, count));
        }
        let mut bytes = Vec::new();
        ciborium::into_writer(&Notice { tables, erase_by }, &mut bytes).map_err(corrupt)?;
        Ok(sealing.put(&notice(domain, inc, position, generation)?, Bytes::from(bytes)).await?)
    }

    /// Applies, in order, every ancestor's notice after the last one this fold applied, each as an erase of this
    /// incarnation's copies followed by the `NoticeApplied` that advances its cursor; then the notices of each lost
    /// ancestor's successor, which reach this incarnation as the lost ancestor's own would. Reports how many it applied.
    pub(super) async fn apply_erasure_notices(&mut self) -> Result<usize> {
        let tenure = self.authority()?;
        let meta = self.state().transactions.head().meta.clone();
        let mut lines: Vec<(Uuid, u64)> = meta.ancestors().iter()
            .map(|ancestor| (Uuid::from_bytes(ancestor.incarnation), ancestor.applied)).collect();
        let links = crate::domain::lost_successors(self.store.as_ref()).await?;
        let own = self.options.database;
        for ancestor in meta.ancestors() {
            for successor in crate::domain::successor_chain(&links, Uuid::from_bytes(ancestor.incarnation)) {
                if successor == own || lines.iter().any(|(inc, _)| *inc == successor) { continue; }
                lines.push((successor, meta.successor_applied(*successor.as_bytes())));
            }
        }
        let mut applied = 0;
        for (inc, after) in lines {
            let (count, stopped) = self.apply_notices_of(tenure, inc, after).await?;
            applied += count;
            if stopped { return Ok(applied); }
        }
        Ok(applied)
    }

    /// Applies `inc`'s notices after `after`; reports how many, and whether a busy erase stopped the pass.
    async fn apply_notices_of(&mut self, tenure: super::Tenure, inc: Uuid, after: u64) -> Result<(usize, bool)> {
        let mut applied = 0;
        let pending = listed(self.store.as_ref(), &self.options.domain, inc).await?.into_iter()
            .filter(|(position, _)| *position > after);
        for (position, generation) in pending {
            let header = read_notice(self.store.as_ref(), &self.options.domain, inc, position, generation).await?;
            let Some(Notice { tables, erase_by }) = header else {
                tracing::error!(
                    metric = "rtdb_erasure_forced_unreadable", inc = %self.options.database, ancestor = %inc, position,
                    "An ancestor's erasure deadline destroyed a notice this incarnation had not applied; its copies of the rows remain",
                );
                break;
            };
            let mut erased = Vec::new();
            for (index, (table, pages)) in tables.into_iter().enumerate() {
                let mut ids = Vec::new();
                for page in 0..pages {
                    ids.extend(read_page(self.store.as_ref(), &self.options.domain, inc, position, generation, index, page).await?);
                }
                erased.push((table, ids));
            }
            self.applying_erase_by = Some(erase_by);
            let committed = self.transact(&erase_request(inc, position, erased)).await;
            self.applying_erase_by = None;
            match committed {
                // An erase waits while the previous erase's generation is not yet destroyed; the notice is applied
                // by a later pass.
                Err(error) if error.category == rtdb_types::AnomalyCategory::Busy => return Ok((applied, true)),
                result => { result?; }
            }
            self.append_control(tenure, Record::NoticeApplied { ancestor: inc, position, erase_by: erase_by.0 }).await?;
            applied += 1;
        }
        Ok((applied, false))
    }
}

/// The erase applying `ancestor`'s notice at `position`, keyed by the notice so that a retry finds its receipt.
fn erase_request(ancestor: Uuid, position: u64, tables: Vec<(TableRef, Vec<EntityId>)>) -> Transact {
    let digest = Sha256::new().chain_update(b"rtdb/erasure-notice/v1").chain_update(ancestor.as_bytes())
        .chain_update(position.to_be_bytes()).finalize();
    Transact {
        custody_request_digest: None,
        request_memory: None,
        key: digest[..16].to_vec(),
        require: vec![],
        window: Window::default(),
        guards: vec![],
        ops: tables.into_iter().map(|(table, ids)| Op::Erase { table, ids }).collect(),
        otherwise: vec![],
        requires: vec![],
    }
}

fn by_table(erased: Vec<(TableRef, EntityId)>) -> std::collections::BTreeMap<TableRef, Vec<EntityId>> {
    let mut tables: std::collections::BTreeMap<TableRef, Vec<EntityId>> = std::collections::BTreeMap::new();
    for (table, id) in erased {
        tables.entry(table).or_default().push(id);
    }
    tables
}
