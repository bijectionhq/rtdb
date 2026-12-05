use std::collections::{BTreeMap, BTreeSet};

use rtdb_store::directory::{Db, Registers, Tagged, registers::{cas_at, placed_reclaim::placed_reclaim_key, read_at}};
use rtdb_unit_store::crypt::{Context, KeyService, ServiceGeneration, open_in_generation, seal_with_service};
use rtdb_types::{
    Anomaly, AnomalyCategory, Result,
    kernel::UnitSeal,
    source::SourceCursor,
    store::ObjectKey,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Digest, erase::arm::RecordedErase};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Known,
    Unknown,
}

const FORMAT: u32 = 1;

/// A readback of a committed frame, including the actual leaf its ciphertext opens with.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaFrame {
    pub digest: Digest,
    pub seal: UnitSeal,
    pub objects: BTreeSet<String>,
}

/// The inventory and inclusive evidence of intake at one applied database cut.
/// The external source owns its bytes. It allocates no RTDB object or key before intake.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SourceCut {
    Unbound,
    Inherited { owner: [u8; 16], binding: u64 },
    External { binding: u64, read_through: SourceCursor },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArmedErase {
    acknowledgement: u64,
    ledger_entry: u64,
    digest: Digest,
    erase_digest: Digest,
}

/// The placed writer's evidence and decisions for one database, read at one register revision.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedHistory {
    database: Uuid,
    writer: u64,
    frames: BTreeMap<u64, ReplicaFrame>,
    catalogs: BTreeMap<u64, Digest>,
    intake: BTreeMap<u64, SourceCut>,
    armed: BTreeMap<u64, ArmedErase>,
    clipped_through: u64,
    disposal: Option<DisposalCut>,
}

impl PlacedHistory {
    fn new(database: Uuid, writer: u64) -> Self {
        Self {
            database, writer, frames: BTreeMap::new(), catalogs: BTreeMap::new(), intake: BTreeMap::new(),
            armed: BTreeMap::new(), clipped_through: 0, disposal: None,
        }
    }

    pub fn source_at(&self, through: u64) -> Option<&SourceCut> {
        self.intake.get(&through)
    }

    pub fn has_frame(&self, position: u64) -> bool {
        self.frames.contains_key(&position)
    }

    pub fn last_intake(&self, through: u64) -> Option<&SourceCut> {
        self.intake.range(..=through).next_back().map(|(_, intake)| intake)
    }

    pub fn armed_ledger_entry(&self, position: u64) -> bool {
        self.armed.values().any(|arm| arm.ledger_entry == position)
    }

    pub fn disposal(&self) -> Option<DisposalCut> {
        self.disposal
    }

    fn covers_replica(&self, after: u64, through: u64) -> bool {
        if after > through { return false; }
        if after == through { return true; }
        u64::try_from(self.frames.range(after + 1..=through).count()).ok() == Some(through - after)
    }

    pub fn collection(&self, checkpoint: (u64, Digest), through: u64) -> Coverage {
        let (after, digest) = checkpoint;
        if self.catalogs.get(&after) == Some(&digest)
            && self.source_at(through).is_some()
            && self.covers_replica(after, through)
        {
            Coverage::Known
        } else {
            Coverage::Unknown
        }
    }

    pub fn names_object(&self, after: u64, through: u64, key: &ObjectKey) -> bool {
        after < through && self.frames.range(after + 1..=through)
            .any(|(_, frame)| frame.objects.contains(key.as_str()))
    }

    fn arm(&mut self, acknowledgement: u64, recorded: RecordedErase, digest: Digest) -> Result<()> {
        let database = rtdb_types::adapter::log_database_id(*self.database.as_bytes());
        let Some((receipt, ledger_entry)) = recorded.entry_for(database) else { return Err(inconsistent()); };
        if ledger_entry > receipt || receipt >= acknowledgement || !self.frames.get(&acknowledgement).is_some_and(|frame| frame.digest == digest) {
            return Err(inconsistent());
        }
        let erase = self.frames.get(&ledger_entry).ok_or_else(uncertified)?;
        let arm = ArmedErase { acknowledgement, ledger_entry, digest, erase_digest: erase.digest };
        insert(&mut self.armed, receipt, &arm)
    }

    fn clip(&mut self, after: u64, through: u64, checkpoint: (u64, Digest), masking: u64) -> Result<()> {
        let (cut, digest) = checkpoint;
        if cut < through || self.catalogs.get(&cut) != Some(&digest) || !self.covers_replica(after, through)
            || self.armed.values().any(|arm| arm.ledger_entry <= through && (arm.acknowledgement > cut || arm.ledger_entry > masking))
        {
            return Err(uncertified());
        }
        self.clipped_through = self.clipped_through.max(through);
        Ok(())
    }
}

pub struct Clip {
    first: u64,
    through: u64,
    history: PlacedHistory,
}

impl Clip {
    pub fn permits_puncture(&self, position: u64, seal: UnitSeal, digest: Digest) -> bool {
        (self.first..=self.through).contains(&position)
            && self.history.frames.get(&position).is_some_and(|frame| frame.seal == seal && frame.digest == digest)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposalCut {
    pub through: u64,
    pub checkpoint: Option<(u64, Digest)>,
}

fn insert<T: Clone + Eq>(map: &mut BTreeMap<u64, T>, at: u64, value: &T) -> Result<()> {
    match map.entry(at) {
        std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(value.clone()); }
        std::collections::btree_map::Entry::Occupied(slot) if slot.get() == value => {}
        _ => return Err(inconsistent()),
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedRevision {
    revision: u64,
    sealed: Vec<u8>,
}

pub struct PlacedReclaim<'a> {
    registers: &'a Registers,
    keys: &'a dyn KeyService,
    database: Uuid,
    key: String,
}

impl<'a> PlacedReclaim<'a> {
    pub fn open(registers: &'a Registers, keys: &'a dyn KeyService, domain: &str, database: Uuid) -> Result<Self> {
        Ok(Self { registers, keys, database, key: placed_reclaim_key(domain, Db(database))? })
    }

    fn generation(&self) -> ServiceGeneration {
        let digest = ring::digest::digest(&ring::digest::SHA256, format!("rtdb.placed-reclaim/{}", self.key).as_bytes());
        ServiceGeneration {
            domain: rtdb_types::kernel::DatabaseId(digest.as_ref().try_into().expect("SHA-256 has 32 bytes")),
            generation: 0,
        }
    }

    fn context(&self, revision: u64) -> Context {
        Context::PlacedReclaim { register: self.generation().domain.0, revision }
    }

    async fn read(&self) -> Result<Option<Tagged<(u64, PlacedHistory)>>> {
        let Some(observed) = read_at::<SealedRevision>(self.registers.objects(), &self.key, FORMAT).await? else { return Ok(None); };
        let revision = observed.value.revision;
        if revision == 0 { return Err(inconsistent()); }
        let plain = open_in_generation(self.keys, self.generation(), self.context(revision), &observed.value.sealed).await
            .map_err(Anomaly::from)?;
        let history: PlacedHistory = serde_json::from_slice(&plain.bytes).map_err(|_| inconsistent())?;
        if history.database != self.database { return Err(inconsistent()); }
        Ok(Some(Tagged { tag: observed.tag, value: (revision, history) }))
    }

    pub async fn history(&self) -> Result<Option<PlacedHistory>> {
        Ok(self.read().await?.map(|revision| revision.value.1))
    }

    async fn change(&self, update: impl Fn(Option<&PlacedHistory>) -> Result<PlacedHistory>) -> Result<PlacedHistory> {
        loop {
            let previous = self.read().await?;
            let next = update(previous.as_ref().map(|revision| &revision.value.1))?;
            if previous.as_ref().is_some_and(|revision| revision.value.1 == next) { return Ok(next); }
            if previous.is_none() { self.keys.create(self.generation()).await?; }
            let revision = previous.as_ref().map_or(0, |previous| previous.value.0).checked_add(1).ok_or_else(inconsistent)?;
            let bytes = serde_json::to_vec(&next).map_err(|_| inconsistent())?;
            let sealed = seal_with_service(self.keys, self.generation(), self.context(revision), &bytes).await?.into_bytes();
            let next_revision = SealedRevision { revision, sealed };
            if cas_at(self.registers.objects(), &self.key, previous.as_ref().map(|revision| &revision.tag), &next_revision, FORMAT)
                .await?.applied().is_some()
            {
                return Ok(next);
            }
        }
    }

    pub async fn install_writer(&self, writer: u64) -> Result<()> {
        self.change(|old| {
            let mut next = old.cloned().unwrap_or_else(|| PlacedHistory::new(self.database, writer));
            if next.writer > writer || next.disposal.is_some() { return Err(inconsistent()); }
            next.writer = writer;
            Ok(next)
        }).await.map(drop)
    }

    pub async fn record_readback(
        &self, writer: u64, at: u64, frame: &ReplicaFrame, checkpoint: Option<(u64, Digest)>, erase: Option<RecordedErase>,
    ) -> Result<()> {
        self.change(|old| {
            let mut next = installed(old, writer)?;
            insert(&mut next.frames, at, frame)?;
            if let Some((through, digest)) = checkpoint {
                if through >= at { return Err(inconsistent()); }
                insert(&mut next.catalogs, through, &digest)?;
            }
            if let Some(erase) = erase { next.arm(at, erase, frame.digest)?; }
            Ok(next)
        }).await.map(drop)
    }

    pub async fn record_checkpoint(&self, writer: u64, through: u64, digest: Digest) -> Result<()> {
        self.change(|old| {
            let mut next = installed(old, writer)?;
            if !next.frames.contains_key(&through) { return Err(uncertified()); }
            insert(&mut next.catalogs, through, &digest)?;
            Ok(next)
        }).await.map(drop)
    }

    pub async fn record_intake(&self, writer: u64, through: u64, inventory: &SourceCut) -> Result<()> {
        self.change(|old| {
            let mut next = installed(old, writer)?;
            if !next.frames.contains_key(&through) { return Err(uncertified()); }
            insert(&mut next.intake, through, inventory)?;
            Ok(next)
        }).await.map(drop)
    }

    pub async fn authorize_clip(
        &self, first: u64, through: u64, checkpoint: (u64, Digest), masking: u64,
    ) -> Result<Clip> {
        let after = first.checked_sub(1).ok_or_else(inconsistent)?;
        let history = self.change(|old| {
            let mut next = old.cloned().ok_or_else(uncertified)?;
            next.clip(after, through, checkpoint, masking)?;
            Ok(next)
        }).await?;
        Ok(Clip { first, through, history })
    }

    pub async fn authorize_disposal(
        &self, ended: rtdb_store::directory::log_ended::Ended, checkpoint: Option<(u64, Digest)>,
    ) -> Result<()> {
        use rtdb_store::directory::log_ended::Ended;
        self.change(|old| {
            let cut = match ended {
                Ended::Dropped(drop) => drop.end().0,
                Ended::Lost(loss) => loss.end(),
            };
            let decision = DisposalCut { through: cut, checkpoint };
            let mut next = match old {
                Some(old) => old.clone(),
                None if cut == 0 => PlacedHistory::new(self.database, 0),
                None => return Err(uncertified()),
            };
            if ended.db() != self.database { return Err(inconsistent()); }
            if let Some(disposed) = next.disposal {
                return if disposed.through == cut { Ok(next) } else { Err(inconsistent()) };
            }
            if !checkpoint.map_or_else(|| cut == 0 || (next.source_at(cut).is_some() && next.covers_replica(0, cut)), |checkpoint| next.collection(checkpoint, cut) == Coverage::Known)
                || next.armed.values().any(|arm| arm.acknowledgement > cut)
            {
                return Err(uncertified());
            }
            next.disposal = Some(decision);
            Ok(next)
        }).await.map(drop)
    }
}

fn installed(old: Option<&PlacedHistory>, writer: u64) -> Result<PlacedHistory> {
    old.filter(|old| old.writer == writer && old.disposal.is_none()).cloned().ok_or_else(inconsistent)
}

pub fn uncertified() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.storage/reclaim-uncertified",
        "Placed reclamation is waiting for certified history at the requested cut")
}

fn inconsistent() -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-evidence", "Conflicting placed reclamation evidence")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_store::directory::registers::decode_at;
    use rtdb_testkit::{local_key_service::LocalKeyService, memory_store::MemoryStore};
    use rtdb_types::{
        adapter::log_database_id,
        kernel::LineageId,
        transaction_api::settlement::Erasure,
    };

    use super::*;
    use crate::erase::arm::admit_erase_recorded;

    fn frame(database: Uuid, position: u8) -> ReplicaFrame {
        ReplicaFrame {
            digest: [position; 32],
            seal: UnitSeal { lineage: LineageId(database.into_bytes()), keyring: [position; 16], object: 0 },
            objects: BTreeSet::new(),
        }
    }

    #[tokio::test]
    async fn certified_coverage_requires_every_frame_and_the_exact_intake_cut() {
        let database = Uuid::from_u128(1);
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let keys = LocalKeyService::default();
        let reclaim = PlacedReclaim::open(&registers, &keys, "test", database).unwrap();
        reclaim.install_writer(1).await.unwrap();
        reclaim.record_readback(1, 2, &frame(database, 2), Some((1, [1; 32])), None).await.unwrap();
        reclaim.record_readback(1, 4, &frame(database, 4), None, None).await.unwrap();
        reclaim.record_intake(1, 2, &SourceCut::Unbound).await.unwrap();
        let checkpoint = (1, [1; 32]);
        assert_eq!(reclaim.history().await.unwrap().unwrap().collection(checkpoint, 4), Coverage::Unknown);
        reclaim.record_intake(1, 4, &SourceCut::Unbound).await.unwrap();
        assert_eq!(reclaim.history().await.unwrap().unwrap().collection(checkpoint, 4), Coverage::Unknown);
        reclaim.record_readback(1, 3, &frame(database, 3), None, None).await.unwrap();
        let history = reclaim.history().await.unwrap().unwrap();
        assert_eq!(history.collection(checkpoint, 4), Coverage::Known);
        assert_eq!(history.collection(checkpoint, 3), Coverage::Unknown);
        assert_eq!(history.collection((1, [9; 32]), 4), Coverage::Unknown);
    }

    #[tokio::test]
    async fn placed_clip_releases_only_the_certified_keys_after_the_arm_checkpoint() {
        let database = Uuid::from_u128(1);
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let keys = LocalKeyService::default();
        let reclaim = PlacedReclaim::open(&registers, &keys, "test", database).unwrap();
        reclaim.install_writer(1).await.unwrap();
        let recorded = admit_erase_recorded(log_database_id(database.into_bytes()), 2, 1, 1, Some((2, Some(Erasure::Pending)))).unwrap();
        let allocated = frame(database, 1);
        reclaim.record_readback(1, 1, &allocated, None, None).await.unwrap();
        reclaim.record_readback(1, 3, &frame(database, 3), Some((2, [2; 32])), Some(recorded)).await.unwrap();
        reclaim.record_readback(1, 4, &frame(database, 4), Some((3, [3; 32])), None).await.unwrap();
        assert!(reclaim.authorize_clip(1, 1, (2, [2; 32]), 1).await.is_err());
        assert!(reclaim.authorize_clip(1, 1, (3, [3; 32]), 0).await.is_err());
        assert!(reclaim.authorize_clip(1, 3, (3, [3; 32]), 1).await.is_err());
        let clip = reclaim.authorize_clip(1, 1, (3, [3; 32]), 1).await.unwrap();
        assert!(clip.permits_puncture(1, allocated.seal, allocated.digest));
        assert!(!clip.permits_puncture(1, frame(database, 2).seal, allocated.digest));
        assert!(!clip.permits_puncture(3, frame(database, 3).seal, [3; 32]));
    }

    #[test]
    fn placed_reclaim_refuses_an_unsealed_register_image() {
        let previous = br#"{"format":0,"value":{"database":"00000000-0000-0000-0000-000000000001"}}"#;
        assert_eq!(decode_at::<SealedRevision>(FORMAT, previous).err().unwrap().code, "rtdb.directory/format-unsupported");
    }
}
