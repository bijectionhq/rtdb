//! Held answers across owners (SHARD-v2 R42, R66 at N > 1).
//!
//! A read across owners answers at one pinned cut, and the dependency record that cut was answered from is held server-side
//! behind one 40-byte authenticated address (the manifest's [`AnswerHandle`]: the cut's position and a digest). The record is
//! **payload-free**: ranges, epochs, digests and the admitted unit and version identities, never a row, a value or a grouped
//! total.
//!
//! **Placement.** Each owner holds its own part, in its own database, under the address of that part (the same family a single
//! database holds its answers in, `held-answers/<database>/…`). Home holds the manifest ([`HeldManifest`]): the cut and, for
//! every owner, the database its part was written to and the part's address. The parts are written first and the manifest
//! last, so a manifest never names a part that is missing; a part with no manifest is an orphan of a crash and lapses with the
//! floor. Because the manifest records each part's database, a part stays found when its owner later moves or is retired.
//!
//! **Retention (R42).** A held set lasts while its cut is retained: every owner's holds below the authoritative floor, the
//! history floor home's `HistoryFloorRaised` records for the whole database, are retired together at the raise
//! (`Sharded::retire_held_answers`). Because the manifest and each part carry the one cut position, a set lapses at every
//! owner at once.
//!
//! **Erasure (R52, R53).** The record carries the admitted dependencies of its answer, and a redemption judges exactly those
//! against each owner's current committed masks (the dependency-scoped certificate, judged by the caller that owns the heads):
//! an erase at an unrelated place leaves the set redeemable. The family purge judges each placed record whole through its
//! manifest and retires only the records an erase reaches, the manifest with every part (`HeldAnswers::purge_matching`).

use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_unit_store::held_answers::{HeldAnswers, HeldManifest, HeldPart};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::own_log::ShardDatabases;

/// Where a database's held sets lie: home's manifest and each owner's part, in the databases of the owners the placement names.
#[derive(Clone)]
pub struct HeldCustody {
    databases: Arc<dyn ShardDatabases>,
    home: Uuid,
    owners: BTreeMap<ShardId, Uuid>,
}

impl HeldCustody {
    /// The custody of `owners`' databases, home's manifest in `home`'s. Home's shard is always `home`'s own database.
    pub fn new(databases: Arc<dyn ShardDatabases>, home: Uuid, mut owners: BTreeMap<ShardId, Uuid>) -> Self {
        owners.insert(ShardId::HOME, home);
        Self { databases, home, owners }
    }

    fn at(&self, database: Uuid) -> Result<HeldAnswers> {
        self.databases.held(database).ok_or_else(AnswerReadToken::invalid)
    }

    /// Holds `parts`, each owner's extent of the payload-free dependency record at the cut `position`, and answers the set's
    /// address. Each part is written to its owner's database before the manifest naming it is written to home's.
    pub async fn hold(&self, position: u64, parts: BTreeMap<ShardId, Vec<u8>>) -> Result<AnswerHandle> {
        let mut placed = BTreeMap::new();
        for (shard, extent) in parts {
            let database = *self.owners.get(&shard).ok_or_else(AnswerReadToken::invalid)?;
            let body = HeldManifest::frame_part(&extent);
            let handle = AnswerHandle::from_body(position, &body);
            self.at(database)?.put(handle, body).await?;
            placed.insert(shard.0, HeldPart { database, handle });
        }
        let manifest = HeldManifest::new(position, placed)?;
        let address = manifest.address();
        self.at(self.home)?.put(address, manifest.body()).await?;
        Ok(address)
    }

    /// Redeems `address`: its manifest and the whole record its parts join into, each part read in the database it was written
    /// to. Invalid where the address names no manifest (it lapsed with the floor or an erase purged it) or where any owner's part
    /// is gone or is not the manifest's. The record's own dependencies are judged against the owners' current masks by the caller.
    pub async fn redeem(&self, address: AnswerHandle) -> Result<(HeldManifest, Vec<u8>)> {
        let home = self.at(self.home)?;
        let manifest = HeldManifest::decode(address, &home.get(address).await?)?;
        let record = home.join(&manifest).await?;
        Ok((manifest, record))
    }

    /// Adopts the parts the retired owner database `database` holds into home's before its disposal sweeps them (SHARD-v2 R42):
    /// a set that names the retired database stays whole while its cut is retained, and its adopted parts lapse with home's
    /// floor. A database the node no longer keeps has nothing left to adopt.
    pub async fn adopt(&self, database: Uuid) -> Result<()> {
        let Some(retired) = self.databases.held(database) else { return Ok(()) };
        retired.adopt_parts_into(&self.at(self.home)?).await
    }

    /// Retires every hold, manifests and parts, below the cut `floor` at home and at every owner: a set lapses at every owner at
    /// once, since each of its records carries the one cut.
    pub async fn retire_before(&self, floor: u64) -> Result<()> {
        for database in self.owners.values().copied().collect::<std::collections::BTreeSet<Uuid>>() {
            if let Some(held) = self.databases.held(database) {
                held.retire_before(floor).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::own_log::MemoryShardDatabases;

    fn custody() -> (HeldCustody, Arc<MemoryShardDatabases>) {
        let databases = Arc::new(MemoryShardDatabases::new());
        let owners = BTreeMap::from([(ShardId(1), Uuid::from_u128(11)), (ShardId(2), Uuid::from_u128(12))]);
        (HeldCustody::new(databases.clone(), Uuid::from_u128(10), owners), databases)
    }

    fn parts() -> BTreeMap<ShardId, Vec<u8>> {
        BTreeMap::from([(ShardId::HOME, b"home ranges ".to_vec()), (ShardId(1), b"one ranges ".to_vec()), (ShardId(2), b"two ranges".to_vec())])
    }

    /// SHARD-v2 R42, R66: each owner holds its own part, framed as a part, in its own database, and home the manifest naming
    /// that database; the set redeems as the one record its parts join into, in shard order. Written unrun.
    #[tokio::test]
    async fn a_set_is_placed_across_owners_and_redeems_as_one_record() {
        let (custody, databases) = custody();
        let address = custody.hold(5, parts()).await.unwrap();
        let (manifest, record) = custody.redeem(address).await.unwrap();
        assert_eq!(record, b"home ranges one ranges two ranges", "every owner's part, in shard order");
        assert_eq!(manifest.part(1).unwrap().database, Uuid::from_u128(11));
        let at_owner = databases.held(Uuid::from_u128(11)).unwrap().get(manifest.part(1).unwrap().handle).await.unwrap();
        assert_eq!(at_owner.as_ref(), HeldManifest::frame_part(b"one ranges ").as_slice(), "a part is framed as a part");
        assert!(custody.redeem(AnswerHandle::from_body(5, b"never held")).await.is_err());
    }

    /// SHARD-v2 R42: a set lapses at every owner at once when the authoritative floor passes its cut, and one at the floor is kept.
    /// Written unrun.
    #[tokio::test]
    async fn a_floor_retires_the_manifest_and_every_part_together() {
        let (custody, _databases) = custody();
        let old = custody.hold(4, parts()).await.unwrap();
        let kept = custody.hold(6, parts()).await.unwrap();
        custody.retire_before(6).await.unwrap();
        assert!(custody.redeem(old).await.is_err(), "below the floor: lapsed at home and every owner");
        assert!(custody.redeem(kept).await.is_ok(), "at the floor: retained");
    }

    /// SHARD-v2 R42, R66: a part that is missing at one owner (lost, or purged by an erase there) refuses the whole set, which is never
    /// redeemed partly. Written unrun.
    #[tokio::test]
    async fn a_set_with_a_missing_part_is_refused_whole() {
        let (custody, databases) = custody();
        let address = custody.hold(5, parts()).await.unwrap();
        databases.held(Uuid::from_u128(12)).unwrap().purge().await.unwrap();
        assert!(custody.redeem(address).await.is_err());
    }

    /// SHARD-v2 R53: the family purge retires only the placed sets an erase reaches, judged whole through home's manifest, with
    /// every part; an unrelated set held at the same cut stays redeemable. Written unrun.
    #[tokio::test]
    async fn the_purge_retires_only_the_sets_an_erase_reaches() {
        let (custody, databases) = custody();
        let reached = custody.hold(5, BTreeMap::from([(ShardId::HOME, b"erased ".to_vec()), (ShardId(1), b"unit".to_vec())])).await.unwrap();
        let unrelated = custody.hold(5, parts()).await.unwrap();
        for database in [10, 11, 12].map(Uuid::from_u128) {
            databases.held(database).unwrap().purge_matching(|record| Ok(record.starts_with(b"erased unit"))).await.unwrap();
        }
        assert!(custody.redeem(reached).await.is_err(), "the reached set is retired");
        assert!(custody.redeem(unrelated).await.is_ok(), "the unrelated set is kept, every part with it");
    }

    /// SHARD-v2 R42: a set survives the retirement of an owner it names: home adopts the owner's part before its database is
    /// swept, and the adopted part lapses with home's floor. Written unrun.
    #[tokio::test]
    async fn a_set_survives_its_owners_retirement_until_the_floor() {
        let (custody, databases) = custody();
        let address = custody.hold(5, parts()).await.unwrap();
        custody.adopt(Uuid::from_u128(12)).await.unwrap();
        databases.held(Uuid::from_u128(12)).unwrap().purge().await.unwrap();
        let (_, record) = custody.redeem(address).await.unwrap();
        assert_eq!(record, b"home ranges one ranges two ranges", "the retired owner's part is read from home");
        custody.retire_before(6).await.unwrap();
        assert!(custody.redeem(address).await.is_err(), "and lapses with the floor");
    }
}
