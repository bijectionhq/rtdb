//! Held answers across owners (SHARD-v2 R42, R66 at N > 1).
//!
//! A read across owners answers at one pinned cut, and the dependency set that cut was answered from is held server-side behind
//! one 40-byte authenticated address ([`AnswerHandle`]: the cut's position and a digest). The set is **payload-free**: ranges,
//! epochs and digests, never a row, a value or a grouped total, so a held set retains nothing an erase could owe.
//!
//! **Placement.** Each owner holds its own part, in its own database, under the address of that part (the same family a single
//! database holds its answers in, `held-answers/<database>/…`). Home holds the manifest: the cut, the common erase certificate
//! and the address of every owner's part. The parts are written first and the manifest last, so a manifest never names a part
//! that is missing; a part with no manifest is an orphan of a crash, holds nothing erasable, and lapses with the floor.
//!
//! **Retention (R42).** A held set lasts while its cut is retained: every owner's holds below the authoritative floor, the
//! history floor home's `HistoryFloorRaised` records for the whole database, are retired together at the raise
//! (`Sharded::retire_held_answers`). Because the manifest and each part carry the one cut position, a set
//! lapses at every owner at once.
//!
//! **Erasure (R52, R53).** The set carries the common erase certificate of its owners at the cut ([`erase_certificate`]); a
//! redemption presents the certificate of the owners' current state, and an erase any owner folded since changes it, so the
//! dependents of the erase are refused as an invalid read witness. An erase's purge retires every owner's holds of the
//! database (`rtdb_erasure`'s family purge reaches each current and retired owner).

use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::own_log::ShardDatabases;

/// The bytes a manifest begins with, which a part's body never does by construction of its digest.
const MANIFEST_TAG: &[u8] = b"rtdb.shard/held-set/v1\0";

/// The certificate of the erasures every owner has folded (SHARD-v2 R52): the owners' erase fingerprints
/// ([`HeadState::erasure_fingerprint`]) in shard order. It changes when any owner folds an erase or revokes one, so a set
/// held under one certificate is never redeemed under another.
pub fn erase_certificate<'a>(owners: impl IntoIterator<Item = (ShardId, &'a HeadState)>) -> [u8; 32] {
    let fingerprints: BTreeMap<ShardId, [u8; 32]> = owners.into_iter().map(|(shard, head)| (shard, head.erasure_fingerprint())).collect();
    let mut digest = Sha256::new_with_prefix(b"rtdb.shard/held-certificate/v1\0");
    for (shard, fingerprint) in fingerprints {
        digest.update(u64::from(shard.0).to_be_bytes());
        digest.update(fingerprint);
    }
    digest.finalize().into()
}

/// The manifest of a held set: its cut, its erase certificate and the address of each owner's part, all at the one cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldSet {
    position: u64,
    certificate: [u8; 32],
    parts: BTreeMap<ShardId, AnswerHandle>,
}

impl HeldSet {
    /// A manifest of `parts`, each addressed at `position`. A set with no part, or a part held at another cut, is invalid.
    pub fn new(position: u64, certificate: [u8; 32], parts: BTreeMap<ShardId, AnswerHandle>) -> Result<Self> {
        if parts.is_empty() || parts.values().any(|part| part.position != position) {
            return Err(AnswerReadToken::invalid());
        }
        Ok(Self { position, certificate, parts })
    }

    pub fn position(&self) -> u64 { self.position }

    pub fn certificate(&self) -> [u8; 32] { self.certificate }

    /// The owners that hold a part of the set.
    pub fn owners(&self) -> impl Iterator<Item = ShardId> + '_ { self.parts.keys().copied() }

    /// The part `shard` holds, if any.
    pub fn part(&self, shard: ShardId) -> Option<AnswerHandle> { self.parts.get(&shard).copied() }

    /// The manifest's canonical bytes: its tag, cut, certificate and the parts in shard order.
    pub fn body(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(MANIFEST_TAG.len() + 8 + 32 + 4 + self.parts.len() * (4 + AnswerHandle::WIDTH));
        body.extend_from_slice(MANIFEST_TAG);
        body.extend_from_slice(&self.position.to_be_bytes());
        body.extend_from_slice(&self.certificate);
        body.extend_from_slice(&u32::try_from(self.parts.len()).unwrap_or(u32::MAX).to_be_bytes());
        for (shard, part) in &self.parts {
            body.extend_from_slice(&shard.0.to_be_bytes());
            body.extend_from_slice(&part.to_bytes());
        }
        body
    }

    /// The 40-byte address of the whole set: what the caller holds.
    pub fn address(&self) -> AnswerHandle { AnswerHandle::from_body(self.position, &self.body()) }

    /// The manifest `body` an `address` names, or invalid where the body is not the address's, is not canonical, or names a part
    /// at another cut.
    pub fn decode(address: AnswerHandle, body: &[u8]) -> Result<Self> {
        if AnswerHandle::from_body(address.position, body) != address {
            return Err(AnswerReadToken::invalid());
        }
        let rest = body.strip_prefix(MANIFEST_TAG).ok_or_else(AnswerReadToken::invalid)?;
        let (position, rest) = rest.split_first_chunk::<8>().ok_or_else(AnswerReadToken::invalid)?;
        let (certificate, rest) = rest.split_first_chunk::<32>().ok_or_else(AnswerReadToken::invalid)?;
        let (count, mut rest) = rest.split_first_chunk::<4>().ok_or_else(AnswerReadToken::invalid)?;
        let mut parts = BTreeMap::new();
        for _ in 0..u32::from_be_bytes(*count) {
            let (shard, tail) = rest.split_first_chunk::<4>().ok_or_else(AnswerReadToken::invalid)?;
            let (handle, tail) = tail.split_at_checked(AnswerHandle::WIDTH).ok_or_else(AnswerReadToken::invalid)?;
            if parts.insert(ShardId(u32::from_be_bytes(*shard)), AnswerHandle::from_bytes(handle)?).is_some() {
                return Err(AnswerReadToken::invalid());
            }
            rest = tail;
        }
        let set = Self::new(u64::from_be_bytes(*position), *certificate, parts)?;
        if !rest.is_empty() || set.position != address.position || set.body() != body {
            return Err(AnswerReadToken::invalid());
        }
        Ok(set)
    }
}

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

    fn at(&self, database: Uuid) -> Result<rtdb_unit_store::held_answers::HeldAnswers> {
        self.databases.held(database).ok_or_else(AnswerReadToken::invalid)
    }

    fn owner(&self, shard: ShardId) -> Result<rtdb_unit_store::held_answers::HeldAnswers> {
        self.at(*self.owners.get(&shard).ok_or_else(AnswerReadToken::invalid)?)
    }

    /// Holds `parts`, each owner's payload-free dependency bytes at the cut `position`, under `certificate`, and answers the set's
    /// address. Each part is written to its owner's database before the manifest is written to home's.
    pub async fn hold(&self, position: u64, certificate: [u8; 32], parts: BTreeMap<ShardId, Vec<u8>>) -> Result<AnswerHandle> {
        let mut handles = BTreeMap::new();
        for (shard, body) in parts {
            let handle = AnswerHandle::from_body(position, &body);
            self.owner(shard)?.put(handle, body).await?;
            handles.insert(shard, handle);
        }
        let set = HeldSet::new(position, certificate, handles)?;
        let address = set.address();
        self.at(self.home)?.put(address, set.body()).await?;
        Ok(address)
    }

    /// Redeems `address` under `certificate`, the erase certificate of the owners' state now: every owner's part, in shard
    /// order. Invalid where the address names no manifest (it lapsed with the floor or an erase purged it), where an erase has
    /// changed the certificate since the set was held, or where any owner's part is gone or is not the manifest's.
    pub async fn redeem(&self, address: AnswerHandle, certificate: [u8; 32]) -> Result<BTreeMap<ShardId, Vec<u8>>> {
        let body = self.at(self.home)?.get(address).await?;
        let set = HeldSet::decode(address, &body)?;
        if set.certificate != certificate {
            return Err(AnswerReadToken::invalid());
        }
        let mut parts = BTreeMap::new();
        for (shard, handle) in &set.parts {
            parts.insert(*shard, self.owner(*shard)?.get(*handle).await?.to_vec());
        }
        Ok(parts)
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
        BTreeMap::from([(ShardId::HOME, b"home ranges".to_vec()), (ShardId(1), b"one ranges".to_vec()), (ShardId(2), b"two ranges".to_vec())])
    }

    /// SHARD-v2 R66: a manifest is canonical, addressed by 40 bytes, and decodes only under its own address. Written unrun.
    #[test]
    fn a_manifest_is_canonical_and_decodes_only_under_its_own_address() {
        let handle = |shard: u32| AnswerHandle::from_body(9, &shard.to_be_bytes());
        let set = HeldSet::new(9, [3; 32], BTreeMap::from([(ShardId(2), handle(2)), (ShardId(1), handle(1))])).unwrap();
        let address = set.address();
        assert_eq!(address.to_bytes().len(), 40);
        assert_eq!(HeldSet::decode(address, &set.body()).unwrap(), set);
        let mut tampered = set.body();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(HeldSet::decode(address, &tampered).is_err(), "the digest binds the whole body");
        assert!(HeldSet::decode(AnswerHandle { position: 8, ..address }, &set.body()).is_err(), "and the cut");
        assert!(HeldSet::new(9, [3; 32], BTreeMap::new()).is_err(), "a set holds a part");
        assert!(HeldSet::new(9, [3; 32], BTreeMap::from([(ShardId(1), AnswerHandle::from_body(8, b"x"))])).is_err(), "every part at the one cut");
    }

    /// SHARD-v2 R42, R66: each owner holds its own part and home the manifest; the set redeems whole under the certificate it was held
    /// under, and an erase an owner folded since changes the certificate, so its dependents are refused. Written unrun.
    #[tokio::test]
    async fn a_set_is_placed_across_owners_and_redeems_only_under_its_erase_certificate() {
        let (custody, _databases) = custody();
        let address = custody.hold(5, [1; 32], parts()).await.unwrap();
        assert_eq!(custody.redeem(address, [1; 32]).await.unwrap(), parts(), "every owner's part, in shard order");
        assert!(custody.redeem(address, [2; 32]).await.is_err(), "an erase an owner folded since refuses the dependents");
        assert!(custody.redeem(AnswerHandle::from_body(5, b"never held"), [1; 32]).await.is_err());
    }

    /// SHARD-v2 R42: a set lapses at every owner at once when the authoritative floor passes its cut, and one at the floor is kept.
    /// Written unrun.
    #[tokio::test]
    async fn a_floor_retires_the_manifest_and_every_part_together() {
        let (custody, _databases) = custody();
        let old = custody.hold(4, [1; 32], parts()).await.unwrap();
        let kept = custody.hold(6, [1; 32], parts()).await.unwrap();
        custody.retire_before(6).await.unwrap();
        assert!(custody.redeem(old, [1; 32]).await.is_err(), "below the floor: lapsed at home and every owner");
        assert!(custody.redeem(kept, [1; 32]).await.is_ok(), "at the floor: retained");
    }

    /// SHARD-v2 R42, R66: a part that is missing at one owner (lost, or purged by an erase there) refuses the whole set, which is never
    /// redeemed partly. Written unrun.
    #[tokio::test]
    async fn a_set_with_a_missing_part_is_refused_whole() {
        let (custody, databases) = custody();
        let address = custody.hold(5, [1; 32], parts()).await.unwrap();
        databases.held(Uuid::from_u128(12)).unwrap().purge().await.unwrap();
        assert!(custody.redeem(address, [1; 32]).await.is_err());
    }
}
