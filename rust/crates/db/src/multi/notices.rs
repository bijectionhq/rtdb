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
use rtdb_store::ObjectKey;
use rtdb_tx::transact::{Op, Transact, Window};
use rtdb_types::{Anomaly, EntityId, Result, TableRef};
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

fn notice(domain: &str, ancestor: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}", notices(domain, ancestor)))?)
}

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erasure-notice", error.to_string())
}

impl MultiDatabase {
    /// The position of the newest erasure notice this incarnation has written, if any.
    pub(super) async fn newest_erasure_notice(&self) -> Result<Option<u64>> {
        let directory = ObjectKey::new(notices(&self.options.domain, self.options.database))?;
        Ok(self.store.list(Some(&directory)).await?.into_iter()
            .filter_map(|object| u64::from_str_radix(object.key.as_str().rsplit('/').next()?, 16).ok())
            .max())
    }

    /// The descendants whose newest registered root has not applied this incarnation's newest notice. Notices are sealed
    /// under the generation their erase retired, so destroying it before they apply loses their erasure sets.
    pub(super) async fn notice_laggards(&self) -> Result<std::collections::BTreeSet<Uuid>> {
        let Some(newest) = self.newest_erasure_notice().await? else { return Ok(Default::default()) };
        let cache = super::page_cache(self.options.cache_bytes, &self.options.memory);
        crate::domain::notice_laggards(&self.store, cache, self.options.database, newest).await
    }

    /// Writes the notice of the erase this incarnation committed at `position`; a retry finds the same notice.
    pub(super) async fn write_erasure_notice(&self, position: u64, erased: Vec<(TableRef, EntityId)>) -> Result<()> {
        let mut bytes = Vec::new();
        ciborium::into_writer(&Notice { erased }, &mut bytes).map_err(corrupt)?;
        let key = notice(&self.options.domain, self.options.database, position)?;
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
            let directory = ObjectKey::new(notices(&self.options.domain, inc))?;
            let mut positions: Vec<u64> = self.store.list(Some(&directory)).await?.into_iter()
                .filter_map(|object| u64::from_str_radix(object.key.as_str().rsplit('/').next()?, 16).ok())
                .filter(|position| *position > ancestor.applied)
                .collect();
            positions.sort_unstable();
            for position in positions {
                let bytes = match self.store.get(&notice(&self.options.domain, inc, position)?).await {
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
