use std::collections::BTreeSet;

use logkeeper_contract::{DbId, RootBasis};
use rtdb_fold_persisted::{
    ledger::{erase_ledger, retirement},
    durable_roots::{self, ColdRoot},
};
use rtdb_log::DatabaseLog;
use rtdb_unit_store::{crypt::lineage, reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{Collected, Reclamation};

/// The single-owner constraints of the whole lineage, including its recursive forks and loss successors.
pub enum SignedLineageFloor {
    Waiting,
    Placed,
    Signed { floor: u64, members: BTreeSet<Uuid> },
}

async fn family_members(store: &UnitStore, issuer: Uuid) -> Result<BTreeSet<Uuid>> {
    let mut root = issuer;
    let mut visited = BTreeSet::from([issuer]);
    while let Some(parent) = lineage::lineage(store, root).await?.parent() {
        if !visited.insert(parent) {
            return Err(Anomaly::from_code(rtdb_unit_store::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
        }
        root = parent;
    }
    let mut members = BTreeSet::new();
    let mut pending = vec![root];
    while let Some(member) = pending.pop() {
        if !members.insert(member) { continue; }
        pending.extend(lineage::children(store, member).await?);
        pending.extend(lineage::disposing_children(store, member).await?);
    }
    if !members.contains(&issuer) {
        return Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The lineage's child index does not yet include the issuer"));
    }
    Ok(members)
}

impl Reclamation<'_> {
    /// The minimum authenticated restorable floor over every database in the lineage.
    /// An unsettled member with no checked published root keeps the whole family waiting.
    pub async fn min_signed_restorable_floor(&self, log: &DatabaseLog) -> Result<SignedLineageFloor> {
        let store = self.storage.store().as_ref();
        let issuer = log.database();
        let family = family_members(store, issuer).await?;
        let records = CollectionRecords::new(store);
        let mut floor = u64::MAX;
        for &member in &family {
            if member != issuer && records.disposal_settled(member).await?.is_some() {
                continue;
            }
            let Some(image) = durable_roots::newest_object(store, member).await? else {
                return Ok(SignedLineageFloor::Waiting);
            };
            let ColdRoot::Root(root) = image.decode()? else {
                return Ok(SignedLineageFloor::Waiting);
            };
            let RootBasis::Checkpoint(checkpoint) = &image.basis else {
                return Ok(SignedLineageFloor::Waiting);
            };
            if checkpoint.db.cell != log.db.cell || checkpoint.db.db != DbId(member.as_u128())
                || !checkpoint.names(&image.root) || checkpoint.verify_evidence(log.verifier.as_ref()).is_err()
                || root.root_publish.writer_history_floor > root.root_publish.frontier.0
            {
                return Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,
                    "A lineage member's root lacks a checkpoint authenticating its floor"));
            }
            let Some(registry) = records.read_root_register(member).await? else {
                return Ok(SignedLineageFloor::Waiting);
            };
            if !registry.root_published().any(|published| published == super::history_floor::root_identity(&root)) {
                return Ok(SignedLineageFloor::Waiting);
            }
            let catalog = self.collection_catalog(member, &root).await?;
            let Some(meta) = catalog.head_image()? else { return Ok(SignedLineageFloor::Waiting) };
            if !catalog.shard_roots().is_empty()
                || meta.shard_placement().shards().any(|shard| shard != rtdb_format::log_record::shard::ShardId::HOME)
            {
                return Ok(SignedLineageFloor::Placed);
            }
            floor = floor.min(root.root_publish.writer_history_floor);
        }
        if family_members(store, issuer).await? != family {
            return Ok(SignedLineageFloor::Waiting);
        }
        Ok(SignedLineageFloor::Signed { floor, members: family })
    }

    pub(super) async fn retire_erases(&self, log: &DatabaseLog) -> Result<Collected> {
        let Some(enabled) = self.storage.retirement_windows() else { return Ok(Collected::default()) };
        let Some(archive) = self.storage.purge_archive() else { return Ok(Collected::default()) };
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let issuer = log.database();
        let objects = self.storage.object_retirement();
        let mut result = Collected::default();
        let mut previous = retirement::frontier(store, domain, issuer).await?;
        if let Some(record) = previous {
            for position in erase_ledger::stored_positions(store, domain, issuer).await?.into_iter().take_while(|at| *at <= record.through) {
                retirement::remove(store, objects, domain, issuer, position).await?;
                result.deleted += 1;
            }
        }
        let (positions, _) = self.storage.purge_positions(issuer).await?;
        if positions.is_empty() { return Ok(result); }
        let (floor, members) = match self.min_signed_restorable_floor(log).await? {
            SignedLineageFloor::Placed => return Ok(result),
            SignedLineageFloor::Waiting => {
                result.pending += 1;
                return Ok(result);
            }
            SignedLineageFloor::Signed { floor, members } => (floor, members),
        };
        let records = CollectionRecords::new(store);
        let now = self.time.witness_scope().await?;
        for position in positions {
            let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
            if !entry.shards.is_empty() {
                break;
            }
            for &(ancestor, erase) in &entry.resolves {
                if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                    result.pending += 1;
                    return Ok(result);
                }
            }
            let archived = archive.read(issuer, position).await?;
            if let Some(archived) = &archived {
                let expected = entry.scope().into_iter()
                    .chain(archived.evidence.databases.iter().map(|member| member.uuid()));
                for member in expected {
                    if !members.contains(&member) && records.disposal_settled(member).await?.is_none() {
                        result.pending += 1;
                        return Ok(result);
                    }
                }
            }
            let Some(eligible) = retirement::retire_through(issuer, position, &entry, &subjects, floor, archived.as_ref(), enabled, now, previous) else {
                result.pending += 1;
                break;
            };
            if family_members(store, issuer).await? != members {
                result.pending += 1;
                break;
            }
            let record = retirement::publish(store, domain, eligible).await?;
            self.storage.after_settlement_input(issuer, position, Some(&entry.anchors)).await?;
            retirement::remove(store, objects, domain, issuer, position).await?;
            previous = Some(record);
            result.deleted += 1;
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_retirement_family_includes_sibling_forks_and_nested_loss_successors() {
        let store = rtdb_unit_store::memory::units();
        let [root, issuer, sibling, grandchild, successor] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        let fork = lineage::Birth::Fork { at: 10, as_of: None };
        lineage::record_child(&store, root, issuer, fork, None).await.unwrap();
        lineage::record_child(&store, root, sibling, fork, None).await.unwrap();
        lineage::record_child(&store, sibling, grandchild, fork, None).await.unwrap();
        lineage::record_loss(&store, grandchild, successor, 9, None).await.unwrap();
        assert_eq!(family_members(&store, issuer).await.unwrap(), BTreeSet::from([root, issuer, sibling, grandchild, successor]));
    }

    #[tokio::test]
    async fn unlink_keeps_a_disposing_fork_in_the_retirement_family() {
        let store = rtdb_unit_store::memory::units();
        let [root, child] = [1, 2].map(Uuid::from_u128);
        lineage::record_child(&store, root, child, lineage::Birth::Fork { at: 10, as_of: None }, None).await.unwrap();
        lineage::hold_disposing_child(&store, root, child).await.unwrap();
        lineage::forget_child(&store, root, child).await.unwrap();
        lineage::remove(&store, child).await.unwrap();
        assert!(lineage::children(&store, root).await.unwrap().is_empty());
        assert_eq!(family_members(&store, root).await.unwrap(), BTreeSet::from([root, child]));
    }
}
