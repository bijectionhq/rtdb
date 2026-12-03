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
use rtdb_types::{Anomaly, EntityId, Result, TableRef, kernel::Pos};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::MultiDatabase;

#[derive(Serialize, Deserialize)]
struct Notice {
    erased: Vec<(TableRef, EntityId)>,
}

/// The directory of `ancestor`'s erasure notices in `domain`.
pub(crate) fn notices(domain: &str, ancestor: Uuid) -> String {
    format!("data/{domain}/erasures/{}", ancestor.simple())
}

/// A notice is named by its position and the generation that seals it, so a listing tells which generation each
/// needs without opening it.
fn notice(domain: &str, ancestor: Uuid, position: u64, generation: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}.{generation:016x}", notices(domain, ancestor)))?)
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

/// The most erased subjects one erasure mask holds; past it the table's tainted files wait for the erasure deadline.
const MAX_MASK_SUBJECTS: usize = 1 << 16;

/// The ordered erase source of one incarnation: its own notices, one per erase it committed, a descendant's applied
/// ancestor erases included.
pub(crate) struct NoticeErasures {
    pub(crate) store: std::sync::Arc<dyn ObjectStore>,
    pub(crate) domain: String,
    pub(crate) inc: Uuid,
}

#[async_trait::async_trait]
impl rtdb_maintenance::ErasedSource for NoticeErasures {
    async fn erased(
        &self, table: &TableRef, since: Pos, through: Pos,
    ) -> Result<Option<Vec<(Pos, std::collections::BTreeSet<rtdb_types::Iid>)>>> {
        let mut erases = Vec::new();
        let mut subjects = 0usize;
        for (position, generation) in listed(self.store.as_ref(), &self.domain, self.inc).await? {
            if position <= since.0 || position > through.0 { continue; }
            let bytes = match self.store.get(&notice(&self.domain, self.inc, position, generation)?).await {
                Ok(bytes) => bytes,
                Err(rtdb_storage::Error::UnitErased { .. }) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let Notice { erased } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
            let iids: std::collections::BTreeSet<_> = erased.iter().filter(|(erased, _)| erased == table).map(|(_, id)| id.iid()).collect();
            subjects = subjects.saturating_add(iids.len());
            if subjects > MAX_MASK_SUBJECTS {
                tracing::warn!(inc = %self.inc, table = %table, "An erasure mask exceeds its bound; the table's tainted files wait");
                return Ok(None);
            }
            if !iids.is_empty() { erases.push((Pos(position), iids)); }
        }
        Ok(Some(erases))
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
        crate::domain::notice_laggards(&self.store, cache, self.options.database, newest).await
    }

    /// Asks the waker to start each descendant that has not applied one of this incarnation's notices, at most once
    /// per collection grace each.
    pub(super) async fn wake_laggards(&mut self) -> Result<()> {
        let Some(waker) = self.options.waker.clone() else { return Ok(()) };
        let now = (self.clock)().0;
        let grace = i64::try_from(self.options.collection_grace.as_micros()).unwrap_or(i64::MAX);
        self.woken.retain(|_, at| now.saturating_sub(*at) < grace);
        for inc in self.notice_laggards(None).await? {
            if !self.woken.contains_key(&inc) {
                waker.wake(inc, WakeReason::ErasureNotice);
                self.woken.insert(inc, now);
            }
        }
        Ok(())
    }

    /// Writes the notice of the pending erase when the holder that committed it stopped before writing it. Nothing is
    /// announced between an erase's commit and its notice, so its record is still in the journal tail; without the
    /// notice the erasure rewrite would witness an erase it cannot mask.
    pub(super) async fn ensure_pending_notice(&self) -> Result<()> {
        let Some(basis) = self.state().transactions.pending_erasure() else { return Ok(()) };
        let written = listed(self.store.as_ref(), &self.options.domain, self.options.database).await?;
        // A timed erase's receipt follows its record by one position.
        for position in [basis.position(), basis.position().saturating_sub(1)] {
            if written.iter().any(|(at, _)| *at == position) { return Ok(()); }
            let lsn = self.state().coordinates.lsn(position)?;
            let page = self.stream.read_record(lsn).await.map_err(crate::journal::journal_error)?;
            let Some((_, bytes)) = page.records.into_iter().find(|(at, _)| *at == lsn) else { continue };
            let erased = super::erased_in(&self.stream.decode(lsn, &bytes).await?.record)?;
            if !erased.is_empty() {
                return self.write_erasure_notice(position, erased).await;
            }
        }
        Err(Anomaly::fault("rtdb.multi/erasure-notice", "The pending erase's record is not in the journal tail"))
    }

    /// Writes the notice of the erase this incarnation committed at `position`, sealed under the current generation,
    /// which the erase's rotation retires; a retry finds the same notice.
    pub(super) async fn write_erasure_notice(&self, position: u64, erased: Vec<(TableRef, EntityId)>) -> Result<()> {
        let mut bytes = Vec::new();
        ciborium::into_writer(&Notice { erased }, &mut bytes).map_err(corrupt)?;
        let key = notice(&self.options.domain, self.options.database, position, self.state().generation)?;
        Ok(self.sealing().put(&key, Bytes::from(bytes)).await?)
    }

    /// Applies, in order, every ancestor's notice after the last one this fold applied, each as an erase of this
    /// incarnation's copies followed by the `NoticeApplied` that advances its cursor. Reports how many it applied.
    pub(super) async fn apply_erasure_notices(&mut self) -> Result<usize> {
        let tenure = self.authority()?;
        let ancestors = self.state().transactions.head().meta.ancestors().to_vec();
        let mut applied = 0;
        for ancestor in ancestors {
            let inc = Uuid::from_bytes(ancestor.incarnation);
            let pending = listed(self.store.as_ref(), &self.options.domain, inc).await?.into_iter()
                .filter(|(position, _)| *position > ancestor.applied);
            for (position, generation) in pending {
                let bytes = match self.store.get(&notice(&self.options.domain, inc, position, generation)?).await {
                    Ok(bytes) => bytes,
                    Err(rtdb_storage::Error::UnitErased { .. }) => {
                        tracing::error!(
                            metric = "rtdb_erasure_forced_unreadable", inc = %self.options.database, ancestor = %inc, position,
                            "An ancestor's erasure deadline destroyed a notice this incarnation had not applied; its copies of the rows remain",
                        );
                        break;
                    }
                    Err(error) => return Err(error.into()),
                };
                let Notice { erased } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
                self.transact(&erase_request(inc, position, erased)).await?;
                self.append_control(tenure, Record::NoticeApplied { ancestor: inc, position }).await?;
                applied += 1;
            }
        }
        Ok(applied)
    }
}

/// The erase applying `ancestor`'s notice at `position`, keyed by the notice so that a retry finds its receipt.
fn erase_request(ancestor: Uuid, position: u64, erased: Vec<(TableRef, EntityId)>) -> Transact {
    let digest = Sha256::new().chain_update(b"rtdb/erasure-notice/v1").chain_update(ancestor.as_bytes())
        .chain_update(position.to_be_bytes()).finalize();
    let mut tables: std::collections::BTreeMap<TableRef, Vec<EntityId>> = std::collections::BTreeMap::new();
    for (table, id) in erased {
        tables.entry(table).or_default().push(id);
    }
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
