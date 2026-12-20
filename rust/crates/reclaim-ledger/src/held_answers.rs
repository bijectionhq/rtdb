//! Immutable custody of the range evidence addressed by a recorded-answer handle.
//!
//! A database holds three kinds of body under its prefix. A **whole** held body is the dependency record of an answer one log
//! served. A read across a database's owners (SHARD-v2 R42, R66) holds the same record divided into **parts**, one in each
//! participating owner's database, and a **manifest** in home's that names each part by owner, database and address. The
//! erasure purge (SHARD-v2 R53) judges each whole record, and a placed record only through its manifest: a part is never
//! judged alone, and it leaves with the manifest that names it.
//!
//! Every body is a read witness in ephemeral custody (`rtdb_unit_store::unit_name::Custody::Ephemeral`): an instance of
//! Logkeeper's `Lease` (`logkeeper_law::Lease`, Lean `Logkeeper.Lease`) fenced just past its cut. The floor advance ends
//! it (`Lease::expire`), and so does its loss (`Lease::observe` of a decided `Lost`): a crash that drops an unsynced body,
//! a torn body that no longer hashes to its address, or a purge that retired it. An ended witness is never usable
//! (`ended_not_usable`), so its redeemer refuses `InvalidReadWitness`, and the read is retried. That is why a witness is
//! held without a barrier, while the floor that ends it is a durable Settlement fact
//! ([`CollectionRecords::raise_held_answer_floor`]).

use std::{collections::BTreeMap, fmt::Write as _};

use rtdb_blob::{error::Error, key::ObjectKey};
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_value::{error::Result, lapse::{Lease, Verdict}};
use uuid::Uuid;

use crate::collection::CollectionRecords;
use rtdb_unit_store::{ephemeral::EphemeralCustody, retirement::ObjectRetirement};

const MAX_HELD_ANSWER_BYTES: usize = 256 * 1024 * 1024;

/// The bytes a placed set's manifest begins with. The second format names each part's database and drops the whole-set
/// erase certificate: redemption judges the set's own dependencies (SHARD-v2 R52).
const MANIFEST_TAG: &[u8] = b"rtdb.held-set/manifest\x02";

/// The bytes each owner's part of a placed set begins with, so that no extent of a record is ever read as a whole record or
/// as a manifest, even the first, which begins with the record's own tag.
const PART_TAG: &[u8] = b"rtdb.held-set/part\x01";

/// Where one owner's part of a placed set lies: the database it was written to and its address there. The database is
/// recorded, not derived from the placement, so a part stays found when its owner later moves or is retired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldPart {
    pub database: Uuid,
    pub handle: AnswerHandle,
}

/// The manifest of a placed held set (SHARD-v2 R42, R66): its cut and each owner's part, all at the one cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldManifest {
    position: u64,
    parts: BTreeMap<u32, HeldPart>,
}

impl HeldManifest {
    /// A manifest of `parts`, keyed by owner shard, each addressed at `position`. A set with no part, or a part held at another
    /// cut, is invalid.
    pub fn new(position: u64, parts: BTreeMap<u32, HeldPart>) -> Result<Self> {
        if parts.is_empty() || parts.values().any(|part| part.handle.position != position) {
            return Err(AnswerReadToken::invalid());
        }
        Ok(Self { position, parts })
    }

    pub fn position(&self) -> u64 { self.position }

    /// Each owner's part, in shard order.
    pub fn parts(&self) -> impl Iterator<Item = (u32, HeldPart)> + '_ { self.parts.iter().map(|(shard, part)| (*shard, *part)) }

    /// The part `shard` holds, if any.
    pub fn part(&self, shard: u32) -> Option<HeldPart> { self.parts.get(&shard).copied() }

    /// Whether `body` is a manifest's.
    pub fn is_manifest(body: &[u8]) -> bool { body.starts_with(MANIFEST_TAG) }

    /// The stored body of one owner's part: its tag and its extent of the record.
    pub fn frame_part(extent: &[u8]) -> Vec<u8> { [PART_TAG, extent].concat() }

    fn is_part(body: &[u8]) -> bool { body.starts_with(PART_TAG) }

    /// The manifest's canonical bytes: its tag, cut and the parts in shard order.
    pub fn body(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(MANIFEST_TAG.len() + 8 + 4 + self.parts.len() * (4 + 16 + AnswerHandle::WIDTH));
        body.extend_from_slice(MANIFEST_TAG);
        body.extend_from_slice(&self.position.to_be_bytes());
        body.extend_from_slice(&u32::try_from(self.parts.len()).unwrap_or(u32::MAX).to_be_bytes());
        for (shard, part) in &self.parts {
            body.extend_from_slice(&shard.to_be_bytes());
            body.extend_from_slice(part.database.as_bytes());
            body.extend_from_slice(&part.handle.to_bytes());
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
        let (count, mut rest) = rest.split_first_chunk::<4>().ok_or_else(AnswerReadToken::invalid)?;
        let mut parts = BTreeMap::new();
        for _ in 0..u32::from_be_bytes(*count) {
            let (shard, tail) = rest.split_first_chunk::<4>().ok_or_else(AnswerReadToken::invalid)?;
            let (database, tail) = tail.split_first_chunk::<16>().ok_or_else(AnswerReadToken::invalid)?;
            let (handle, tail) = tail.split_at_checked(AnswerHandle::WIDTH).ok_or_else(AnswerReadToken::invalid)?;
            let part = HeldPart { database: Uuid::from_bytes(*database), handle: AnswerHandle::from_bytes(handle)? };
            if parts.insert(u32::from_be_bytes(*shard), part).is_some() {
                return Err(AnswerReadToken::invalid());
            }
            rest = tail;
        }
        let manifest = Self::new(u64::from_be_bytes(*position), parts)?;
        if !rest.is_empty() || manifest.position != address.position || manifest.body() != body {
            return Err(AnswerReadToken::invalid());
        }
        Ok(manifest)
    }
}

/// How a read witness's lease ended: the floor passed its cut, or its custody lost it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WitnessEnd {
    Lapsed,
    Lost,
}

/// Whether the witness held at cut `position` is usable under `floor`, given whether its body was `found` intact: the
/// lease fenced just past its cut (`Lease::pending_at`), expired at the floor (`Lease::expire`: ended once
/// `position < floor`), ended by its loss (`Lease::observe` of a decided `Lost`), judged at its own cut (`Lease::usable`,
/// which is its end's half there: `usable_pending_iff`). A cut past the lease's fence range is refused, never clamped.
fn witness_usable(position: u64, floor: u64, found: bool) -> bool {
    let Some(at) = i64::try_from(position).ok() else { return false };
    let Some(fence) = at.checked_add(1) else { return false };
    let lease = Lease::<WitnessEnd>::pending_at(fence).expire(Some(i64::try_from(floor).unwrap_or(i64::MAX)), WitnessEnd::Lapsed);
    let lease = if found { lease } else { lease.observe(Verdict::Decided(WitnessEnd::Lost)) };
    lease.usable(Some(at))
}

/// What the purge decided for one stored body.
enum Judged {
    Keep,
    Remove,
    /// A manifest whose record the purge reached, or that no longer names a complete record: it leaves with its parts.
    RemoveSet(HeldManifest),
}

/// A database's read witnesses, in ephemeral custody. It holds no durable write: the floor it is judged at is raised by
/// its durable owner, [`CollectionRecords::raise_held_answer_floor`], and its bodies leave only through an
/// [`ObjectRetirement`] its caller holds.
#[derive(Clone)]
pub struct HeldAnswers {
    custody: EphemeralCustody,
    database: Uuid,
}

impl HeldAnswers {
    pub fn new(custody: EphemeralCustody, database: Uuid) -> Self {
        Self { custody, database }
    }

    pub fn prefix(database: Uuid) -> String {
        format!("held-answers/{}", database.simple())
    }

    fn directory(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::new(Self::prefix(self.database))?)
    }

    fn key(&self, handle: AnswerHandle) -> Result<ObjectKey> {
        let mut digest = String::with_capacity(2 * handle.digest.len());
        for byte in handle.digest {
            write!(&mut digest, "{byte:02x}").expect("writing to a String");
        }
        let name = ObjectKey::new(format!("{:016x}/{digest}", handle.position))?;
        Ok(self.directory()?.join(&name)?)
    }

    /// Holds the witness `body` at `handle`, without a barrier. A witness whose lease the floor already ended is refused.
    /// A key a crash left holding a torn body is a witness already lost: holding it again is not refused, and its redeemer
    /// refuses it until the floor or the erasure pass retires it.
    pub async fn hold(&self, handle: AnswerHandle, body: Vec<u8>) -> Result<()> {
        if body.len() > MAX_HELD_ANSWER_BYTES || AnswerHandle::from_body(handle.position, &body) != handle {
            return Err(AnswerReadToken::invalid());
        }
        if !witness_usable(handle.position, self.floor().await?, true) { return Err(AnswerReadToken::invalid()); }
        match self.custody.hold(&self.key(handle)?, body.into()).await {
            Ok(()) | Err(Error::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn get(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        self.find(handle).await?.ok_or_else(AnswerReadToken::invalid)
    }

    /// The body `handle` names while its lease is usable, or `None` once the floor or its loss ended it.
    async fn find(&self, handle: AnswerHandle) -> Result<Option<bytes::Bytes>> {
        let key = self.key(handle)?;
        let size = match self.custody.head_fresh(&key).await {
            Ok(head) => usize::try_from(head.size).ok().filter(|size| *size <= MAX_HELD_ANSWER_BYTES)
                .ok_or_else(AnswerReadToken::invalid)?,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let body = match self.custody.read_exact(&key, size).await {
            Ok(body) if AnswerHandle::from_body(handle.position, &body) == handle => Some(body),
            Ok(_) | Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        let usable = witness_usable(handle.position, self.floor().await?, body.is_some());
        Ok(body.filter(|_| usable))
    }

    /// The whole record a placed `manifest` divides (SHARD-v2 R66): each owner's part, read in the database it was written to,
    /// joined in shard order. Invalid where any part is gone or is not a part.
    pub async fn join(&self, manifest: &HeldManifest) -> Result<Vec<u8>> {
        self.try_join(manifest).await?.ok_or_else(AnswerReadToken::invalid)
    }

    async fn try_join(&self, manifest: &HeldManifest) -> Result<Option<Vec<u8>>> {
        let mut record = Vec::new();
        for (_, part) in manifest.parts() {
            // Where the manifest names it or, once that owner was retired, where home adopted it.
            let named = Self::new(self.custody.clone(), part.database).find(part.handle).await?;
            let found = match named { Some(body) => Some(body), None => self.find(part.handle).await? };
            let Some(body) = found else { return Ok(None) };
            let Some(extent) = body.strip_prefix(PART_TAG) else { return Ok(None) };
            if record.len().saturating_add(extent.len()) > MAX_HELD_ANSWER_BYTES { return Ok(None); }
            record.extend_from_slice(extent);
        }
        Ok(Some(record))
    }

    async fn floor(&self) -> Result<u64> {
        CollectionRecords::held_answer_floor(&self.custody, self.database).await
    }

    pub async fn collect_retired(&self, retirement: &ObjectRetirement) -> Result<usize> {
        let floor = self.floor().await?;
        if floor == 0 { return Ok(0); }
        self.retire(retirement, |position| position < floor, None::<fn(&[u8]) -> Result<bool>>).await
    }

    pub async fn purge(&self, retirement: &ObjectRetirement) -> Result<()> {
        self.retire(retirement, |_| true, None::<fn(&[u8]) -> Result<bool>>).await.map(drop)
    }

    /// Retires every record `matches` reaches (SHARD-v2 R53): each whole record, and each placed record joined from the parts its
    /// manifest names, with the manifest and all its parts. A part is never judged alone: it leaves with its manifest, and an
    /// orphan a crash left between part and manifest lapses with the floor. A manifest that no longer names a complete record is
    /// unredeemable and leaves with what remains of it.
    pub async fn purge_matching(&self, retirement: &ObjectRetirement, matches: impl Fn(&[u8]) -> Result<bool>) -> Result<()> {
        self.retire(retirement, |_| true, Some(matches)).await.map(drop)
    }

    async fn judge(&self, key: &ObjectKey, size: u64, matches: &impl Fn(&[u8]) -> Result<bool>) -> Result<Judged> {
        let size = usize::try_from(size).ok().filter(|size| *size <= MAX_HELD_ANSWER_BYTES).ok_or_else(AnswerReadToken::invalid)?;
        let body = match self.custody.read_exact(key, size).await {
            Ok(body) => body,
            Err(Error::MissingObject(_)) => return Ok(Judged::Keep),
            // Torn between its head and its read: a lost witness, retired unjudged.
            Err(Error::CorruptUnit { .. }) => return Ok(Judged::Remove),
            Err(error) => return Err(error.into()),
        };
        if HeldManifest::is_part(&body) { return Ok(Judged::Keep); }
        let address = self.handle_at(key)?;
        if !HeldManifest::is_manifest(&body) {
            // A body that is not its address's is a lost witness (a torn unsynced write): never judged, retired.
            if AnswerHandle::from_body(address.position, &body) != address { return Ok(Judged::Remove); }
            return Ok(if matches(&body)? { Judged::Remove } else { Judged::Keep });
        }
        // A manifest that no longer decodes under its address is lost too; the parts it named lapse with the floor.
        let Ok(manifest) = HeldManifest::decode(address, &body) else { return Ok(Judged::Remove) };
        let Some(record) = self.try_join(&manifest).await? else { return Ok(Judged::RemoveSet(manifest)) };
        Ok(if matches(&record)? { Judged::RemoveSet(manifest) } else { Judged::Keep })
    }

    /// Adopts every part this database holds into `home`'s, under the same address (SHARD-v2 R42): what a retired owner's
    /// database does before its disposal sweeps its prefix, so a set that names it stays whole while its cut is retained. The
    /// adopted copy is found where the manifest's database no longer holds it, lapses with home's floor and leaves with its
    /// manifest. Idempotent: a repeat after a crash writes the same bytes again.
    pub async fn adopt_parts_into(&self, home: &HeldAnswers) -> Result<()> {
        let directory = self.directory()?;
        let mut after = None;
        loop {
            let page = self.custody.list_page(&directory, after.as_ref(), 128).await?;
            for object in page.entries {
                let size = usize::try_from(object.size).ok().filter(|size| *size <= MAX_HELD_ANSWER_BYTES)
                    .ok_or_else(AnswerReadToken::invalid)?;
                match self.custody.read_exact(&object.key, size).await {
                    Ok(body) if HeldManifest::is_part(&body) => {
                        let handle = self.handle_at(&object.key)?;
                        if witness_usable(handle.position, home.floor().await?, true) {
                            home.hold(handle, body.to_vec()).await?;
                        }
                    }
                    Ok(_) | Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            let Some(next) = page.next else { return Ok(()) };
            after = Some(next);
        }
    }

    /// The handle a stored key names: its cut and digest.
    fn handle_at(&self, key: &ObjectKey) -> Result<AnswerHandle> {
        let directory = self.directory()?;
        let (position, digest) = key.strip_prefix(&directory).and_then(|suffix| {
            let (position, digest) = suffix.as_str().split_once('/')?;
            Some((u64::from_str_radix(position, 16).ok()?, digest.to_owned()))
        }).ok_or_else(AnswerReadToken::invalid)?;
        let mut bytes = [0u8; 32];
        if digest.len() != 2 * bytes.len() { return Err(AnswerReadToken::invalid()); }
        for (byte, pair) in bytes.iter_mut().zip(digest.as_bytes().chunks(2)) {
            let pair = std::str::from_utf8(pair).map_err(|_| AnswerReadToken::invalid())?;
            *byte = u8::from_str_radix(pair, 16).map_err(|_| AnswerReadToken::invalid())?;
        }
        Ok(AnswerHandle { position, digest: bytes })
    }

    async fn retire(
        &self, retirement: &ObjectRetirement, retired: impl Fn(u64) -> bool,
        matches: Option<impl Fn(&[u8]) -> Result<bool>>,
    ) -> Result<usize> {
        let directory = self.directory()?;
        let mut after = None;
        let mut deleted = 0;
        loop {
            let page = self.custody.list_page(&directory, after.as_ref(), 128).await?;
            for object in page.entries {
                let key = object.key;
                let position = key.strip_prefix(&directory)
                    .and_then(|suffix| suffix.as_str().split_once('/').and_then(|(position, _)| u64::from_str_radix(position, 16).ok()))
                    .ok_or_else(AnswerReadToken::invalid)?;
                if retired(position) {
                    let judged = match &matches {
                        None => Judged::Remove,
                        Some(matches) => self.judge(&key, object.size, matches).await?,
                    };
                    match judged {
                        Judged::Keep => {}
                        Judged::Remove => {
                            retirement.retire_lease(&self.custody, &key).await?;
                            deleted += 1;
                        }
                        // The first missing part makes the answer unredeemable. Keep the
                        // manifest until every part is retired so a retry still names them.
                        Judged::RemoveSet(manifest) => {
                            for (_, part) in manifest.parts() {
                                let owner = Self::new(self.custody.clone(), part.database);
                                retirement.retire_lease(&self.custody, &owner.key(part.handle)?).await?;
                                retirement.retire_lease(&self.custody, &self.key(part.handle)?).await?;
                            }
                            retirement.retire_lease(&self.custody, &key).await?;
                            deleted += 1;
                        }
                    }
                }
            }
            let Some(next) = page.next else { return Ok(deleted) };
            after = Some(next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use rtdb_unit_store::unit_store::UnitStore;

    fn answer_store() -> (Arc<UnitStore>, ObjectRetirement) {
        use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_store::PlaintextTier;

        let leaf = MemoryBlobStore::new("held-answer-test");
        let (opened, retirement) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let (store, _) = UnitStore::open_provider(opened, rtdb_keys::memory::boot_clock_keyrings(), PlaintextTier::Off).unwrap();
        (Arc::new(store), ObjectRetirement::new(Arc::new(retirement)))
    }

    /// A torn witness (an unsynced body that no longer hashes to its address) is a lost lease: redemption refuses it,
    /// holding it again is not refused, and the purge retires it without judging its bytes.
    #[tokio::test]
    async fn a_torn_witness_is_refused_and_retired_unjudged() {
        let (objects, retirement) = answer_store();
        let holds = HeldAnswers::new(objects.ephemeral_custody(), Uuid::from_u128(42));
        let address = AnswerHandle::from_body(1, b"admitted answer");
        let key = holds.key(address).unwrap();
        objects.ephemeral_custody().hold(&key, bytes::Bytes::from_static(b"torn answer")).await.unwrap();

        assert!(holds.get(address).await.unwrap_err().is(&AnswerReadToken::invalid().kind), "a lost lease refuses");
        holds.hold(address, b"admitted answer".to_vec()).await.unwrap();
        holds.purge_matching(&retirement, |_| panic!("judged an unauthenticated body")).await.unwrap();
        assert!(matches!(objects.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }

    /// The witness lease (`Lease::pending_at` past its cut): usable at and above the floor while held, ended by the floor
    /// (`Lease::expire`) and by its loss (`Lease::observe`), never usable once ended (`ended_not_usable`), and refused at a
    /// cut past the fence range rather than clamped.
    #[test]
    fn a_witness_is_usable_only_while_its_lease_is_pending() {
        assert!(witness_usable(5, 5, true));
        assert!(witness_usable(5, 0, true));
        assert!(!witness_usable(4, 5, true), "the floor ends it");
        assert!(!witness_usable(5, 5, false), "its loss ends it");
        assert!(!witness_usable(4, 5, false));
        assert!(!witness_usable(u64::MAX, 0, true));
        assert!(!witness_usable(i64::MAX as u64, 0, true), "no fence past the range");
        assert!(!witness_usable(i64::MAX as u64 - 1, u64::MAX, true), "a floor past the range ends every lease");
    }

    #[tokio::test]
    async fn held_answers_survive_reopen_and_retire_by_cut_and_database() {
        let (objects, retirement) = answer_store();
        let db = Uuid::from_u128(42);
        let before = AnswerHandle::from_body(1, b"range-a");
        let retained = AnswerHandle::from_body(2, b"range-b");
        let holds = HeldAnswers::new(objects.ephemeral_custody(), db);
        let other = HeldAnswers::new(objects.ephemeral_custody(), Uuid::from_u128(43));
        holds.hold(before, b"range-a".to_vec()).await.unwrap();
        holds.hold(retained, b"range-b".to_vec()).await.unwrap();
        other.hold(before, b"range-a".to_vec()).await.unwrap();

        let reopened = HeldAnswers::new(objects.ephemeral_custody(), db);
        let before_key = reopened.key(before).unwrap();
        assert_eq!(reopened.get(before).await.unwrap().as_ref(), b"range-a");
        CollectionRecords::new(&objects).raise_held_answer_floor(db, 2).await.unwrap();
        CollectionRecords::new(&objects).raise_held_answer_floor(db, 1).await.unwrap();
        assert!(reopened.get(before).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(reopened.hold(before, b"range-a".to_vec()).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(objects.head_fresh(&before_key).await.is_ok());
        assert_eq!(reopened.collect_retired(&retirement).await.unwrap(), 1);
        assert!(matches!(objects.head_fresh(&before_key).await, Err(Error::MissingObject(_))));
        assert_eq!(reopened.get(retained).await.unwrap().as_ref(), b"range-b");
        reopened.purge(&retirement).await.unwrap();
        assert!(reopened.get(retained).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert_eq!(other.get(before).await.unwrap().as_ref(), b"range-a");
    }

    /// Holds `record` across two owner databases under a manifest in `home`'s, the way placed custody does.
    async fn hold_placed(objects: &Arc<UnitStore>, home: Uuid, position: u64, record: &[u8]) -> (AnswerHandle, HeldManifest) {
        let (first, second) = record.split_at(record.len() / 2);
        let mut parts = BTreeMap::new();
        for (shard, extent) in [(0u32, first), (1, second)] {
            let database = Uuid::from_u128(100 + u128::from(shard));
            let body = HeldManifest::frame_part(extent);
            let handle = AnswerHandle::from_body(position, &body);
            HeldAnswers::new(objects.ephemeral_custody(), database).hold(handle, body).await.unwrap();
            parts.insert(shard, HeldPart { database, handle });
        }
        let manifest = HeldManifest::new(position, parts).unwrap();
        let address = manifest.address();
        HeldAnswers::new(objects.ephemeral_custody(), home).hold(address, manifest.body()).await.unwrap();
        (address, manifest)
    }

    /// SHARD-v2 R66: a manifest is canonical, names each part's database, and decodes only under its own address. Written unrun.
    #[test]
    fn a_manifest_is_canonical_and_decodes_only_under_its_own_address() {
        let part = |shard: u32| HeldPart { database: Uuid::from_u128(u128::from(shard)), handle: AnswerHandle::from_body(9, &shard.to_be_bytes()) };
        let manifest = HeldManifest::new(9, BTreeMap::from([(2, part(2)), (1, part(1))])).unwrap();
        let address = manifest.address();
        assert_eq!(HeldManifest::decode(address, &manifest.body()).unwrap(), manifest);
        assert_eq!(manifest.part(2).unwrap().database, Uuid::from_u128(2));
        let mut tampered = manifest.body();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(HeldManifest::decode(address, &tampered).is_err(), "the digest binds the whole body");
        assert!(HeldManifest::decode(AnswerHandle { position: 8, ..address }, &manifest.body()).is_err(), "and the cut");
        assert!(HeldManifest::new(9, BTreeMap::new()).is_err(), "a set holds a part");
        let elsewhere = HeldPart { database: Uuid::nil(), handle: AnswerHandle::from_body(8, b"x") };
        assert!(HeldManifest::new(9, BTreeMap::from([(1, elsewhere)])).is_err(), "every part at the one cut");
    }

    /// SHARD-v2 R66: the parts join, in shard order, into the very record that was divided; a missing part refuses the set.
    /// Written unrun.
    #[tokio::test]
    async fn a_placed_record_joins_from_the_databases_its_manifest_names() {
        let (objects, retirement) = answer_store();
        let home = HeldAnswers::new(objects.ephemeral_custody(), Uuid::from_u128(1));
        let (_, manifest) = hold_placed(&objects, Uuid::from_u128(1), 5, b"rtdb.held-answer record").await;
        assert_eq!(home.join(&manifest).await.unwrap(), b"rtdb.held-answer record");
        HeldAnswers::new(objects.ephemeral_custody(), Uuid::from_u128(101)).purge(&retirement).await.unwrap();
        assert!(home.join(&manifest).await.is_err(), "a set is never redeemed partly");
    }

    /// SHARD-v2 R53, R66: the purge judges a placed record whole, through its manifest, and retires only a record it reaches,
    /// with its manifest and every part; an unrelated record and its parts are kept, and no part is judged alone, though the
    /// first begins with the record's own bytes. Written unrun.
    #[tokio::test]
    async fn the_purge_retires_only_the_placed_records_it_reaches_with_their_parts() {
        let (objects, retirement) = answer_store();
        let home_id = Uuid::from_u128(1);
        let home = HeldAnswers::new(objects.ephemeral_custody(), home_id);
        let (erased, erased_manifest) = hold_placed(&objects, home_id, 5, b"erased-unit record").await;
        let (kept, kept_manifest) = hold_placed(&objects, home_id, 5, b"unrelated record").await;
        let single = AnswerHandle::from_body(5, b"erased-unit single");
        home.hold(single, b"erased-unit single".to_vec()).await.unwrap();
        let reaches = |record: &[u8]| -> Result<bool> {
            assert!(!HeldManifest::is_part(record) && !HeldManifest::is_manifest(record), "only whole records are judged");
            Ok(record.starts_with(b"erased-unit"))
        };
        for database in [home_id, Uuid::from_u128(100), Uuid::from_u128(101)] {
            HeldAnswers::new(objects.ephemeral_custody(), database).purge_matching(&retirement, reaches).await.unwrap();
        }
        assert!(home.get(erased).await.is_err(), "the reached manifest is retired");
        for (_, part) in erased_manifest.parts() {
            assert!(HeldAnswers::new(objects.ephemeral_custody(), part.database).get(part.handle).await.is_err(), "with every part");
        }
        assert!(home.get(single).await.is_err(), "a reached whole record is retired");
        assert!(home.get(kept).await.is_ok(), "an unrelated set is kept");
        assert_eq!(home.join(&kept_manifest).await.unwrap(), b"unrelated record");
    }

    /// SHARD-v2 R42: a retired owner's parts are adopted by home before its database is swept, so the set stays whole while its
    /// cut is retained; the floor and the purge then retire the adopted copies with the set. Written unrun.
    #[tokio::test]
    async fn a_retired_owners_parts_are_adopted_by_home_and_leave_with_their_set() {
        let (objects, retirement) = answer_store();
        let home_id = Uuid::from_u128(1);
        let home = HeldAnswers::new(objects.ephemeral_custody(), home_id);
        let retired = HeldAnswers::new(objects.ephemeral_custody(), Uuid::from_u128(101));
        let (address, manifest) = hold_placed(&objects, home_id, 5, b"kept-unit record").await;
        retired.adopt_parts_into(&home).await.unwrap();
        retired.adopt_parts_into(&home).await.unwrap();
        retired.purge(&retirement).await.unwrap();
        assert_eq!(home.join(&manifest).await.unwrap(), b"kept-unit record", "joined from home's adopted copy");
        home.purge_matching(&retirement, |record| Ok(record.starts_with(b"kept-unit"))).await.unwrap();
        assert!(home.get(address).await.is_err(), "the reached set leaves");
        let adopted = manifest.part(1).unwrap().handle;
        assert!(home.get(adopted).await.is_err(), "with home's adopted copy of its part");
    }
}
