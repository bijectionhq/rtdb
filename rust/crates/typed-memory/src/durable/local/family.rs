//! Passive single-writer family checkpoints. One directory lock, one
//! authenticated generation, no per-member journal or independent rename.
use std::{collections::BTreeMap, fs, io::{self, Write}, path::Path};

use bincode::Options;
use rtdb_crypto::symmetric::{Aes256Siv, hkdf_sha256};

use rtdb_typed::{purge::ErasureState, submit::Submit};
use rtdb_value::{coord::{TimedCut, Version}, format_tag, hash::Digest, labels::DecisionVisibility, timestamp::Timestamp};

use super::{Directory, Locked, invalid};
use crate::memory::{
    ForkShare, LocalClock, MemoryDatabase, StampRefusal, SubmitOrder,
    family::{Families, KeptCopy, transaction::Progress, transition::{FamilyCut, FamilyMember, SettlementReport}},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_step;
use family_step::{FamilyTurn, Moment, Roster};

const NAME: &str = "family.bin";
const DOMAIN: &[u8] = format_tag::named(b"rtdb/typed-memory/durable-family/v2\0");
type Id = [u8; 16];
type Members = BTreeMap<Id, MemoryDatabase>;
type Opening = BTreeMap<Id, [u8; 32]>;

/// Each database and the host projection at exactly the same committed turn.
/// The metadata is opaque to RTDB. Use a host schema version in it.
#[derive(Default)]
pub struct FamilyState {
    pub(crate) families: Families,
    pub(crate) members: Members,
    pub metadata: Vec<u8>,
}

impl FamilyState {
    /// Rebuild the enclosing installation once, consuming the entire recovered
    /// image. An ordinary transaction cannot mutate the raw member map.
    pub fn into_parts(self) -> (Families, Members, Vec<u8>) {
        (self.families, self.members, self.metadata)
    }

    /// A memory view. Use this state's erase_status for durable evidence.
    pub fn member(&self, id: Id) -> Option<&MemoryDatabase> { self.members.get(&id) }

    /// A decision made inside this transaction still owes publication.
    pub fn erase_status(&self, id: Id, erase: &[u8; 16]) -> io::Result<ErasureState> {
        self.member(id).ok_or_else(|| invalid("missing erase issuer"))?
            .durable_erase_status(erase).map_err(io::Error::other)
    }

    pub fn root(&self, id: Id) -> Option<Id> { self.families.root(id) }

    /// The native route binds the retry identity, ordered predecessor,
    /// visibility and clock. Commit the returned settlement report with
    /// any installation metadata in the same transaction.
    pub fn submit(
        &mut self, id: Id, request: &Submit, principal: Digest, visibility: &DecisionVisibility, clock: LocalClock,
    ) -> io::Result<(Result<SubmitOrder, StampRefusal>, SettlementReport)> {
        self.families.submit(id, &mut self.members, request, principal, visibility, clock).map_err(io::Error::other)
    }

    pub fn restore(&mut self, selected: FamilyCut, keep: Option<KeptCopy>) -> io::Result<Option<TimedCut>> {
        let db = self.members.get_mut(&selected.database).ok_or_else(|| invalid("missing restore member"))?;
        let restored = self.families.restore(db, selected, keep).map_err(io::Error::other)?;
        if let Some(copy) = restored.copy { self.members.insert(copy.cut().basis.database_id(), copy); }
        Ok(restored.marker)
    }

    pub fn reclaim(&mut self, id: Id, through: Version) -> io::Result<rtdb_history::history_pin::RaisedFloor<TimedCut>> {
        let db = self.members.get_mut(&id).ok_or_else(|| invalid("missing collection member"))?;
        let raised = db.reclaim(through).map_err(io::Error::other)?;
        self.families.trim(id, db.retained_floor().0).map_err(io::Error::other)?;
        Ok(raised)
    }

    pub fn progress(&mut self, id: Id) -> io::Result<Progress> {
        self.families.progress(id, &mut self.members).map_err(io::Error::other)
    }

    /// Install a new independent root. Its token key need not be the directory key.
    pub fn create_root(&mut self, id: Id, token_key: [u8; 32]) -> io::Result<()> {
        let root = MemoryDatabase::create(id, token_key);
        self.families.register_root(&root).map_err(io::Error::other)?;
        self.members.insert(id, root);
        Ok(())
    }

    /// Install a kept copy at an exact retained position.
    pub fn fork(&mut self, parent: Id, at: u64, child: KeptCopy, share: ForkShare<'_>) -> io::Result<()> {
        let source = self.members.get(&parent).ok_or_else(|| invalid("missing fork parent"))?;
        let id = child.id;
        let copy = self.families.fork(source, at, child, share).map_err(io::Error::other)?;
        self.members.insert(id, copy);
        Ok(())
    }

    pub fn retire(&mut self, id: Id) -> io::Result<()> {
        let db = self.members.get_mut(&id).ok_or_else(|| invalid("missing retiring member"))?;
        self.families.drop_member(db).map_err(io::Error::other)?;
        self.members.remove(&id);
        Ok(())
    }

    fn detached(&self) -> io::Result<Self> {
        require!(self.members.iter().all(identified), "misidentified family member");
        Ok(Self {
            families: self.families.clone(),
            members: self.families.fork_members(self.members.values()).map_err(io::Error::other)?,
            metadata: self.metadata.clone(),
        })
    }
}

/// Whether a member stands under the identity of its database.
fn identified((id, db): (&Id, &MemoryDatabase)) -> bool {
    family_step::is_identified(u128::from_be_bytes(*id), u128::from_be_bytes(db.cut().basis.database_id()))
}

impl Families {
    /// The lineage of a database that has pending work, with the member that takes the work on.
    fn pending_root(&self, database: &MemoryDatabase) -> io::Result<Option<(Id, Id)>> {
        if !database.has_pending_progress() { return Ok(None); }
        let id = database.cut().basis.database_id();
        let root = self.root(id).ok_or_else(|| invalid("unregistered family member"))?;
        Ok(Some((root, id)))
    }

    /// Retry pending mask settlement and retained key work once per affected
    /// lineage, including lineages whose issuer has retired. The caller must
    /// publish the updated projections before admitting traffic.
    pub fn recover_pending<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, members: &mut BTreeMap<K, T>,
    ) -> io::Result<bool> {
        let mut pending = BTreeMap::new();
        for member in members.values() {
            if let Some((root, id)) = self.pending_root(member.view())? { pending.entry(root).or_insert(id); }
        }
        for &id in pending.values() { self.progress(id, members).map_err(io::Error::other)?; }
        Ok(family_step::owes_turn(pending.len()))
    }
}

/// For hosts that already own an exclusive transaction lock and their own
/// projections. Keep this value under that lock. Never expose a candidate
/// before publish returns. After an error discard that candidate and reopen.
pub struct FamilyDirectory {
    directory: Locked,
    scope: Id,
    cipher: Aes256Siv,
    sequence: u64,
    stopped: bool,
}

fn cipher(scope: Id, storage_key: &[u8; 32]) -> io::Result<Aes256Siv> {
    require!(family_step::names_scope(u128::from_be_bytes(scope)), "a family directory requires a nonzero scope");
    let key = hkdf_sha256::<64>(&scope, storage_key, &[DOMAIN]).map_err(|_| invalid("invalid family opening key"))?;
    Ok(Aes256Siv::new(&key))
}

fn uncertain() -> io::Error { io::Error::other("reopen the family directory after an uncertain turn") }

/// The body of an image: each live member and the membership at one `sequence`, with the caller's metadata.
fn encoded(sequence: u64, families: &Families, members: &[&MemoryDatabase], metadata: &[u8]) -> io::Result<Vec<u8>> {
    let keys: Opening = members.iter().map(|db| db.family_opening()).collect();
    require!(family_step::roster_is_whole(members.len(), keys.len(), families.len()), "incomplete family roster");
    let image = match family_step::roster_form(keys.len()) {
        Roster::Directory => families.snapshot(),
        Roster::Members => families.export_full_snapshot_bytes(members.iter().copied()),
    }.map_err(io::Error::other)?;
    bincode::serialize(&(sequence, keys, image, metadata)).map_err(|_| invalid("cannot encode family checkpoint"))
}

fn restored(keys: &Opening, image: &[u8]) -> io::Result<(Families, Members)> {
    match family_step::roster_form(keys.len()) {
        Roster::Directory => {
            let directory = Families::reopen(image).map_err(io::Error::other)?;
            require!(family_step::needs_no_key(directory.len()), "missing member tokens");
            Ok((directory, BTreeMap::new()))
        }
        Roster::Members => Families::from_full_snapshot_bytes(keys, image).map_err(io::Error::other),
    }
}

impl FamilyDirectory {
    /// Create a new durable directory. Supply the same externally retained
    /// namespace and secret on open, independently of any member or founder.
    pub fn create<'a>(
        path: impl AsRef<Path>, scope: Id, storage_key: &[u8; 32],
        families: &Families, members: impl IntoIterator<Item = &'a MemoryDatabase>, metadata: &[u8],
        now: impl FnOnce() -> Timestamp,
    ) -> io::Result<Self> {
        let cipher = cipher(scope, storage_key)?;
        let directory = Locked::create(path.as_ref())?;
        let mut owner = Self {
            directory, scope, cipher, sequence: family_step::first_sequence(), stopped: family_step::stops_at(Moment::Opened),
        };
        owner.publish(families, members, metadata, now)?;
        Ok(owner)
    }

    /// Refuse a missing or damaged published image, even if a staged file is complete.
    /// Reissue the exact recovered bytes under lock before allowing another turn.
    pub fn open(path: impl AsRef<Path>, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp) -> io::Result<(Self, FamilyState)> {
        let mut cipher = cipher(scope, storage_key)?;
        let directory = Locked::acquire(path.as_ref(), false)?;
        let sealed = fs::read(directory.root.join(NAME))?;
        let body = format_tag::body(DOMAIN, &sealed).ok_or_else(|| invalid("unknown family directory format"))?;
        let bytes = cipher.open(&[DOMAIN, &scope], body).map_err(|_| invalid("family image authentication failed"))?;
        let (sequence, keys, image, metadata): (u64, Opening, Vec<u8>, Vec<u8>) =
            bincode::DefaultOptions::new().with_fixint_encoding().with_limit(bytes.len() as u64)
                .deserialize(&bytes).map_err(|_| invalid("invalid family checkpoint"))?;
        require!(family_step::is_published(sequence), "missing family sequence");
        let (families, members) = restored(&keys, &image)?;
        // A previous rename may have completed before its directory barrier.
        // Never interpret leftover staging bytes as an acknowledged turn.
        directory.replace(NAME, |file| file.write_all(&sealed))?;
        let mut owner = Self { directory, scope, cipher, sequence, stopped: family_step::stops_at(Moment::Staged) };
        let live: Vec<_> = members.values().collect();
        owner.date_removals(&families, &live, &metadata, sequence, now)?;
        owner.stopped = family_step::stops_at(Moment::Opened);
        Ok((owner, FamilyState { families, members, metadata }))
    }

    pub fn scope(&self) -> Id { self.scope }
    pub fn sequence(&self) -> u64 { self.sequence }
    pub fn stopped(&self) -> bool { self.stopped }
    pub fn stop(&mut self) { self.stopped = family_step::stops_at(Moment::Ended); }

    /// Refuses an owner that does not know which image the disk holds.
    fn require_certain(&self) -> io::Result<()> {
        if family_step::may_go_on(self.stopped) { Ok(()) } else { Err(uncertain()) }
    }

    /// Inquire under the same installation lock used for publication.
    /// Memory settlement alone never proves replacement of the prior image.
    pub fn erase_status(
        &self, db: &MemoryDatabase, erase: &[u8; 16],
    ) -> Result<ErasureState, rtdb_value::error::Anomaly> {
        use rtdb_value::error::{Anomaly, Kind, UnavailableKind};
        if !family_step::may_go_on(self.stopped) {
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::LogUnavailable).code(),
                "Reopen the family directory after an uncertain turn"));
        }
        db.durable_erase_status(erase)
    }

    /// Commit every live member plus the caller's exact metadata, including
    /// retries and directory-only decisions after the last database retires.
    pub fn publish<'a>(
        &mut self, families: &Families, members: impl IntoIterator<Item = &'a MemoryDatabase>, metadata: &[u8],
        now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        let sequence = match family_step::begin_family(&mut self.stopped, self.sequence) {
            FamilyTurn::Stopped => return Err(uncertain()),
            FamilyTurn::Exhausted => return Err(invalid("family sequence exhausted")),
            FamilyTurn::Write(sequence) => sequence,
        };
        let members: Vec<_> = members.into_iter().collect();
        self.replace(families, &members, metadata, sequence)?;
        self.date_removals(families, &members, metadata, sequence, now)?;
        self.sequence = sequence;
        self.stopped = family_step::stops_at(Moment::Landed);
        Ok(())
    }

    /// The replacement removed the old roots. Date those removals under
    /// the same exclusive turn, then persist the dates in the same logical
    /// generation. A crash between replacements is repaired on opening.
    fn date_removals(
        &mut self, families: &Families, members: &[&MemoryDatabase], metadata: &[u8], sequence: u64,
        now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        let retired: Vec<_> = members.iter().filter_map(|db| {
            let positions = db.ready_for_publication();
            (!positions.is_empty()).then_some((*db, positions))
        }).collect();
        if retired.is_empty() { return Ok(()); }
        let observed = now();
        for (db, positions) in retired {
            db.record_publication(&positions, observed).map_err(io::Error::other)?;
        }
        self.replace(families, members, metadata, sequence)
    }

    fn replace(&mut self, families: &Families, members: &[&MemoryDatabase], metadata: &[u8], sequence: u64) -> io::Result<()> {
        let bytes = encoded(sequence, families, members, metadata)?;
        let sealed = self.cipher.seal(&[DOMAIN, &self.scope], &bytes).map_err(|_| invalid("cannot seal family checkpoint"))?;
        self.directory.replace(NAME, |file| {
            file.write_all(DOMAIN)?;
            file.write_all(&sealed)
        })?;
        Ok(())
    }
}

/// Standalone transactions over linked RTDB databases. A transaction mutates
/// a detached candidate. Returning Err discards it without touching disk.
pub struct LocalFamily {
    owner: FamilyDirectory,
    state: FamilyState,
}

// Do not open a hosted directory as a standalone transaction and thereby
// bypass the host's projection, policy and receipt updates.
fn standalone_key(scope: Id, key: &[u8; 32]) -> io::Result<[u8; 32]> {
    hkdf_sha256::<32>(&scope, key, &[DOMAIN, b"/standalone"]).map(|derived| *derived)
        .map_err(|_| invalid("invalid standalone directory key"))
}

impl LocalFamily {
    pub fn create(path: impl AsRef<Path>, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp) -> io::Result<Self> {
        let state = FamilyState::default();
        let owner = FamilyDirectory::create(path, scope, &standalone_key(scope, storage_key)?,
            &state.families, state.members.values(), &state.metadata, now)?;
        Ok(Self { owner, state })
    }

    pub fn open(path: impl AsRef<Path>, scope: Id, storage_key: &[u8; 32], mut now: impl FnMut() -> Timestamp) -> io::Result<Self> {
        let (mut owner, mut state) = FamilyDirectory::open(path, scope, &standalone_key(scope, storage_key)?, &mut now)?;
        if state.families.recover_pending(&mut state.members)? { owner.publish(&state.families, state.members.values(), &state.metadata, now)?; }
        Ok(Self { owner, state })
    }

    pub fn sequence(&self) -> u64 { self.owner.sequence() }

    /// Read the committed evidence without publishing a new generation.
    pub fn erase_status(&self, id: Id, erase: &[u8; 16]) -> io::Result<ErasureState> {
        self.owner.require_certain()?;
        self.state.erase_status(id, erase)
    }

    /// Inspect a linked snapshot without opening a publication turn. Reads can
    /// retain answer handles internally even through a shared reference, so
    /// this observer cannot alter the installed image. To retain a handle
    /// for a subsequent write, request it inside a transaction instead.
    pub fn observe<R>(&self, read: impl FnOnce(&FamilyState) -> R) -> io::Result<R> {
        Ok(read(&self.snapshot()?))
    }

    pub fn snapshot(&self) -> io::Result<FamilyState> {
        self.owner.require_certain()?;
        self.state.detached()
    }

    pub fn transaction<T>(&mut self, now: impl FnOnce() -> Timestamp, apply: impl FnOnce(&mut FamilyState) -> io::Result<T>) -> io::Result<T> {
        let mut candidate = self.snapshot()?;
        let answer = apply(&mut candidate)?;
        let next = candidate.detached()?;
        self.owner.publish(&next.families, next.members.values(), &next.metadata, now)?;
        self.state = next;
        Ok(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_published_generation_can_restore_members_and_retry_metadata() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let (root, child) = ([3; 16], [4; 16]);
        let mut store = LocalFamily::create(&path, scope, &key, || Timestamp(100))?;
        assert!(LocalFamily::open(&path, scope, &key, || Timestamp(100)).is_err());
        let first = store.sequence();
        assert!(store.transaction::<()>(|| Timestamp(100), |state| {
            state.metadata = b"never".to_vec();
            Err(io::Error::other("aborted"))
        }).is_err());
        assert_eq!(store.sequence(), first);
        assert!(store.snapshot()?.metadata.is_empty());
        let applied = store.transaction(|| Timestamp(100), |state| {
            let parent = MemoryDatabase::create(root, [5; 32]);
            state.families.register_root(&parent).map_err(io::Error::other)?;
            let branch = state.families.fork(
                &parent, 0, KeptCopy { id: child, token_key: [6; 32] }, ForkShare::Branch(None),
            ).map_err(io::Error::other)?;
            let cut = branch.cut();
            state.members.insert(root, parent);
            state.members.insert(child, branch);
            state.metadata = b"receipt".to_vec();
            Ok(cut)
        })?;
        let generation = store.sequence();
        drop(store);
        let committed = fs::read(path.join(NAME))?;
        fs::write(path.join("family.bin.tmp"), b"partial")?;
        assert!(LocalFamily::open(&path, [9; 16], &key, || Timestamp(100)).is_err());
        assert!(LocalFamily::open(&path, scope, &[9; 32], || Timestamp(100)).is_err());
        assert!(FamilyDirectory::open(&path, scope, &key, || Timestamp(100)).is_err());
        let mut store = LocalFamily::open(&path, scope, &key, || Timestamp(100))?;
        assert_eq!(store.sequence(), generation);
        let snapshot = store.snapshot()?;
        assert_eq!(snapshot.members[&child].cut(), applied);
        assert_eq!(snapshot.metadata, b"receipt");
        fs::create_dir(path.join("family.bin.tmp"))?;
        assert_eq!(store.observe(|state| state.member(child).unwrap().cut())?, applied);
        assert_eq!(store.sequence(), generation);
        assert!(store.transaction(|| Timestamp(100), |state| {
            state.metadata.clear();
            Ok(())
        }).is_err());
        assert!(store.snapshot().is_err());
        drop(store);
        fs::remove_dir(path.join("family.bin.tmp"))?;
        assert_eq!(fs::read(path.join(NAME))?, committed);
        fs::write(path.join("family.bin.tmp"), &committed)?;
        fs::write(path.join(NAME), &committed[..committed.len() - 1])?;
        assert!(LocalFamily::open(&path, scope, &key, || Timestamp(100)).is_err());
        fs::remove_dir_all(path)
    }
}

#[cfg(test)]
#[test]
fn the_last_retirement_keeps_its_receipt_and_fences_reused_ids() -> io::Result<()> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (scope, key) = ([1; 16], [2; 32]);
    let mut store = LocalFamily::create(&path, scope, &key, || Timestamp(100))?;
    store.transaction(|| Timestamp(100), |state| state.create_root(scope, [3; 32]))?;
    store.transaction(|| Timestamp(100), |state| {
        state.retire(scope)?;
        state.metadata = b"ended".to_vec();
        Ok(())
    })?;
    drop(store);
    let mut reopened = LocalFamily::open(&path, scope, &key, || Timestamp(100))?;
    assert!(reopened.snapshot()?.members.is_empty());
    assert_eq!(reopened.snapshot()?.metadata, b"ended");
    assert!(reopened.transaction(|| Timestamp(100), |state| state.create_root(scope, [4; 32])).is_err());
    drop(reopened);
    fs::remove_dir_all(path)
}
