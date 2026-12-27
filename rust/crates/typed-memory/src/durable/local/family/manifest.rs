//! The journal authenticates the manifest as a unit. Only a checkpoint
//! materializes every record. Changes and replay share the previous root.
use std::{collections::{BTreeMap, BTreeSet}, io, sync::Arc};
use bincode::Options;
use rtdb_value::{codec::{CanonicalCodec, Committed}, framing::Framing};

use crate::durable::stored::FamilyRecordHeader;

use crate::memory::family::image::SnapshotEntries;
use super::{FamilySet, FamilyWriters, FamilyMetadata, FamilyState, Id, Members, MemoryDatabase, Opening, Roster, delta, family_step, invalid, journal::IMAGE_LIMIT};

#[path = "manifest_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod manifest_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod manifest_w35_step;
mod tree;
use manifest_step::{CONTROL, CUT, Edit, HOST, Role, Turn};
use manifest_w35_step::{Source, image_bytes, source_of};
use tree::Node;

type Digest = [u8; 32];
type Key = [u8; 25];
const DIRECTORY: Key = [0; 25];
const FIXED: usize = 25 + 4;

fn key(kind: u8, id: Id, at: u64) -> Key {
    let mut bytes = [0; 25];
    bytes[0] = kind;
    bytes[1..17].copy_from_slice(&id);
    bytes[17..].copy_from_slice(&at.to_be_bytes());
    bytes
}

fn append_record(bytes: &mut Framing, index: Key, body: &[u8]) {
    let size = u32::try_from(body.len()).expect("bounded family record").to_le_bytes();
    FamilyRecordHeader { index, size }.commit(bytes);
    bytes.fixed(body);
}

/// The membership with its keys and the projection of the host, as one record.
fn encode_directory(keys: &Opening, directory: &[u8], projection: &[u8]) -> io::Result<Vec<u8>> {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(IMAGE_LIMIT as u64)
        .serialize(&(keys, directory, projection)).map_err(|error| match *error {
            bincode::ErrorKind::SizeLimit => io::Error::from(io::ErrorKind::FileTooLarge),
            _ => invalid("invalid family directory"),
        })
}

fn decode_directory(bytes: &[u8]) -> io::Result<(Opening, Vec<u8>, Vec<u8>)> {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(bytes.len() as u64).reject_trailing_bytes()
        .deserialize(bytes).map_err(|_| invalid("invalid family directory"))
}

/// The first record of `bytes`, its body, and what follows. Its key has to come after `prior`.
fn next_record<'a>(bytes: &'a [u8], prior: Option<&Key>) -> io::Result<(Key, &'a [u8], &'a [u8])> {
    let next = bytes.first_chunk::<25>().ok_or_else(|| invalid("short family record key"))?;
    require!(prior.is_none_or(|old| old < next), "family records out of order");
    let (FamilyRecordHeader { index, size }, rest) = FamilyRecordHeader::restore(bytes)
        .map_err(|_| invalid("short family record length"))?;
    let (body, rest) = rest.split_at_checked(u32::from_le_bytes(size) as usize).ok_or_else(|| invalid("short family record"))?;
    Ok((index, body, rest))
}

/// The records of an image, sorted by what they hold.
#[derive(Default)]
struct Parts {
    /// The controls of each member, followed by its cuts in their order.
    records: BTreeMap<Id, Vec<u8>>,
    timeline: BTreeMap<(Id, u64), Arc<[u8]>>,
    cuts: usize,
}

impl Parts {
    /// Takes the records in the order of their keys, so the controls of a member come before its cuts.
    fn take(&mut self, keys: &Opening, index: Key, part: Arc<[u8]>) -> io::Result<()> {
        if index == DIRECTORY { return Ok(()); }
        let mut id = [0; 16];
        id.copy_from_slice(&index[1..17]);
        require!(keys.contains_key(&id), "record outside family roster");
        let at = u64::from_be_bytes(index[17..].try_into().expect("fixed record key"));
        match manifest_step::role_of(index[0], at) {
            Role::Controls => { self.records.insert(id, part.to_vec()); }
            Role::Cut => {
                self.records.get_mut(&id).ok_or_else(|| invalid("cut without controls"))?.extend_from_slice(&part);
                self.cuts += 1;
            }
            Role::Host => { self.timeline.insert((id, at), part); }
            Role::Unknown => return Err(invalid("unknown family record")),
        }
        Ok(())
    }
}

/// The changed keys describe the transition from the immediate predecessor.
/// A new candidate shares its root and starts a fresh set even after replay.
#[derive(Default)]
pub(super) struct Image {
    root: Option<Arc<Node>>,
    changed: BTreeSet<Key>,
}

impl Image {
    fn begin(previous: Option<&Self>) -> Self {
        Self { root: previous.and_then(|image| image.root.clone()), changed: BTreeSet::new() }
    }

    fn get(&self, index: &Key) -> Option<&Arc<[u8]>> {
        self.root.as_ref()?.get(index)
    }

    fn visit(&self, start: Key, end: Key, mut emit: impl FnMut(Key, &Arc<[u8]>)) {
        if let Some(root) = &self.root { root.visit(&start, &end, &mut emit); }
    }

    fn edit(&mut self, index: Key, next: Option<Arc<[u8]>>) {
        let prior = self.get(&index);
        let (present, same) = (prior.is_some(), prior == next.as_ref());
        match manifest_step::edit_of(present, same, next) {
            Edit::Keep => return,
            Edit::Put(data) => self.root = Some(Node::put(self.root.as_ref(), index, data)),
            Edit::Drop => self.root = self.root.as_ref().and_then(|tree| tree.without(&index)),
        }
        self.changed.insert(index);
    }

    /// Retiring one member visits only its records and the control roster.
    fn retire(&mut self, keys: &Opening) {
        let mut retired = Vec::new();
        self.visit(key(CONTROL, [0; 16], 0), key(CONTROL, [255; 16], 0), |index, _| {
            let id: Id = index[1..17].try_into().expect("fixed record key");
            if !keys.contains_key(&id) { retired.push(id); }
        });
        for id in retired {
            self.edit(key(CONTROL, id, 0), None);
            for kind in [CUT, HOST] {
                let mut removed = Vec::new();
                self.visit(key(kind, id, 0), key(kind, id, u64::MAX), |index, _| removed.push(index));
                for index in removed { self.edit(index, None); }
            }
        }
    }

    fn cut(&mut self, db: &MemoryDatabase, at: u64) -> io::Result<()> {
        let next = db.journal_entry(at).map_err(io::Error::other)?;
        self.edit(key(CUT, db.cut().basis.database_id(), at), next.map(Arc::from));
        Ok(())
    }

    /// A cut participates in its own record and its immediate successor's edit.
    /// When a prefix goes, the first survivor becomes the base even if its entry is unchanged.
    fn recut(&mut self, db: &MemoryDatabase, source: Source<&SnapshotEntries>) -> io::Result<()> {
        let changed = match source {
            Source::Detached(entries) => entries.edits(db).collect(),
            Source::Edited => db.journal_edits().map_err(io::Error::other)?
                .ok_or_else(|| invalid("family member lacks a publication baseline"))?,
            Source::Retained => return db.retained_positions().try_for_each(|at| self.cut(db, at)),
        };
        let mut records = changed.clone();
        for &at in &changed {
            if let Some(next) = db.journal_successor(at) { records.insert(next); }
        }
        for at in records { self.cut(db, at)?; }
        Ok(())
    }

    fn history(&mut self, db: &MemoryDatabase, previous: Option<&Self>, detached: Option<&SnapshotEntries>) -> io::Result<()> {
        let cut = db.cut();
        let id = cut.basis.database_id();
        let floor = db.retained_floor().0;
        let head = cut.basis.position();
        let expected = db.retained_count();
        let known = previous.is_some_and(|old| old.get(&key(CONTROL, id, 0)).is_some());
        self.recut(db, source_of(detached, known))?;
        let root = self.root.as_ref().ok_or_else(|| invalid("empty family manifest"))?;
        let spanned = root.count(&key(CUT, id, floor), &key(CUT, id, head));
        let held = root.count(&key(CUT, id, 0), &key(CUT, id, u64::MAX));
        require!(manifest_step::history_is_whole(spanned, held, expected), "inconsistent family history");
        Ok(())
    }

    pub(super) fn capture<A: FamilyWriters>(
        families: &FamilySet<A>, members: &[&MemoryDatabase], metadata: &FamilyMetadata, previous: Option<&Self>,
    ) -> io::Result<Self> {
        Self::capture_members(families, members, metadata, previous, None)
    }

    pub(super) fn capture_members<A: FamilyWriters>(
        families: &FamilySet<A>, members: &[&MemoryDatabase], metadata: &FamilyMetadata, previous: Option<&Self>,
        detached: Option<&BTreeMap<Id, SnapshotEntries>>,
    ) -> io::Result<Self> {
        let keys: Opening = members.iter().map(|db| db.family_opening()).collect();
        require!(family_step::roster_is_whole(members.len(), keys.len(), families.len()), "incomplete family roster");
        let mut controls = BTreeMap::new();
        let directory = match family_step::roster_form(keys.len()) {
            Roster::Directory => families.snapshot(),
            Roster::Members => families.journal_controls(members, &mut controls),
        }.map_err(io::Error::other)?;
        let envelope = encode_directory(&keys, &directory, &metadata.directory)?;
        let mut image = Self::begin(previous);
        image.retire(&keys);
        image.edit(DIRECTORY, Some(envelope.into()));
        for (id, bytes) in controls {
            image.edit(key(CONTROL, id, 0), Some(bytes.into()));
        }
        for (&(id, at), update) in &metadata.edits {
            require!(keys.contains_key(&id), "host evidence outside roster");
            image.edit(key(HOST, id, at), update.clone());
        }
        for db in members {
            let entries = detached.and_then(|prior| prior.get(&db.cut().basis.database_id()));
            image.history(db, previous, entries)?;
        }
        // The candidate is complete. Charge its final extent, after
        // tombstones and replacements, before touching the journal.
        image.admit(IMAGE_LIMIT)?;
        Ok(image)
    }

    /// The opener recovers opaque host evidence and uses the ordinary
    /// family decoder to validate the ledger, leases and every native cut.
    pub(super) fn restore<A: FamilyWriters>(&self) -> io::Result<FamilyState<A>> {
        let bytes = self.get(&DIRECTORY).ok_or_else(|| invalid("missing family directory"))?;
        let (keys, directory, projection) = decode_directory(bytes)?;
        let parts = self.parts(&keys)?;
        let (families, members) = match family_step::roster_form(keys.len()) {
            Roster::Directory => {
                let families = FamilySet::<A>::reopen(&directory).map_err(io::Error::other)?;
                require!(family_step::needs_no_key(families.len()), "missing member tokens");
                (families, Members::new())
            }
            Roster::Members => FamilySet::<A>::from_journal(&keys, &directory, parts.records).map_err(io::Error::other)?,
        };
        let mut read = 0usize;
        for (&id, db) in &members { read += self.baseline(id, db)?; }
        require!(manifest_step::cuts_are_read(parts.cuts, read), "orphan family cut");
        Ok(FamilyState { families, members, metadata: projection, timeline: parts.timeline, identity: Arc::new(()) })
    }

    fn parts(&self, keys: &Opening) -> io::Result<Parts> {
        let mut ordered = Vec::new();
        self.visit(DIRECTORY, [255; 25], |index, part| ordered.push((index, part.clone())));
        let mut parts = Parts::default();
        for (index, part) in ordered { parts.take(keys, index, part)?; }
        Ok(parts)
    }

    /// Starts the publications of a reopened member from the cuts that this image holds, and counts them.
    fn baseline(&self, id: Id, db: &MemoryDatabase) -> io::Result<usize> {
        let mut pending = imbl::OrdSet::new();
        let mut read = 0usize;
        for at in db.retained_positions() {
            let part = self.get(&key(CUT, id, at)).ok_or_else(|| invalid("misplaced history record"))?;
            // Reopening may shed ended rows at the retained floor. Such
            // a root must publish its new encoding at the next turn.
            if db.journal_entry(at).map_err(io::Error::other)?.as_deref() != Some(&**part) {
                pending.insert(at);
            }
            read += 1;
        }
        db.journal_baseline(pending);
        Ok(read)
    }

    /// The decoded image obeys the limit that its writer had to meet.
    fn bound(&self) -> io::Result<()> {
        require!(family_step::manifest_fits(self.root.as_ref().map(|node| node.extent), IMAGE_LIMIT), "invalid family image extent");
        Ok(())
    }

    fn admit(&self, limit: usize) -> io::Result<()> {
        let root = self.root.as_ref().ok_or_else(|| invalid("missing family manifest"))?;
        if !family_step::manifest_fits(Some(root.extent), limit) {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        Ok(())
    }

    pub(super) fn digest(&self) -> Digest {
        self.root.as_ref().expect("family directory record").commitment
    }

    pub(super) fn checkpoint_len(&self) -> usize {
        image_bytes(self.root.as_ref().map(|root| root.extent))
    }

    pub(super) fn checkpoint(&self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        self.visit(DIRECTORY, [255; 25], |index, part| append_record(&mut bytes, index, part));
        bytes.into_bytes()
    }

    /// A zero-length change drops a record. Even the delta for a present
    /// empty record starts with its four-byte decoded size.
    pub(super) fn changes(&self, before: &Self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        for index in &self.changed {
            let change = match self.get(index) {
                Some(part) => delta::encode(before.get(index).map_or(&[][..], |p| &**p), part),
                None => Vec::new(),
            };
            append_record(&mut bytes, *index, &change);
        }
        bytes.into_bytes()
    }

    /// The bytes of a record: a checkpoint holds them, and a change holds a delta against the previous image.
    fn decoded(previous: Option<&Self>, index: &Key, body: &[u8], available: usize) -> io::Result<Vec<u8>> {
        match previous {
            Some(old) => delta::apply(old.get(index).map_or(&[][..], |p| &**p), body, available),
            None => Ok(body.to_vec()),
        }
    }

    pub(super) fn read(mut bytes: &[u8], previous: Option<&Self>) -> io::Result<Self> {
        let mut image = Self::begin(previous);
        let mut prior = None;
        let mut room = IMAGE_LIMIT;
        while !bytes.is_empty() {
            let (index, body, rest) = next_record(bytes, prior.as_ref())?;
            prior = Some(index);
            bytes = rest;
            let available = match manifest_step::record_turn(previous.is_some(), body.len(), room) {
                Turn::Drop => {
                    require!(image.get(&index).is_some(), "missing removed family record");
                    image.edit(index, None);
                    continue;
                }
                Turn::Full => return Err(invalid("too many family records")),
                Turn::Decode(available) => available,
            };
            let data = Self::decoded(previous, &index, body, available)?;
            room = family_step::manifest_space(room, data.len()).ok_or_else(|| invalid("oversize family record"))?;
            image.edit(index, Some(data.into()));
        }
        image.bound()?;
        Ok(image)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, io, sync::Arc};
    use crate::memory::family::{Families, Standalone};
    use super::{CUT, DIRECTORY, FamilyMetadata, HOST, Image, MemoryDatabase, key};

    #[test]
    fn capacity_is_measured_after_removals_and_only_preflight_can_refuse() -> io::Result<()> {
        use super::super::{FamilyError, admission_error};
        let mut image = Image::default();
        image.edit(DIRECTORY, Some(Arc::from([1])));
        let room = image.checkpoint().len();
        image.admit(room)?;
        let at = key(HOST, [7; 16], 2);
        image.edit(at, Some(Arc::from([2])));
        let too_large = image.admit(room).unwrap_err();
        assert!(matches!(FamilyError::from(io::Error::from(io::ErrorKind::FileTooLarge)), FamilyError::Local(_)));
        assert!(matches!(admission_error(too_large), FamilyError::Capacity));
        assert!(matches!(admission_error(io::ErrorKind::InvalidData.into()), FamilyError::Local(_)));
        image.edit(at, None);
        image.admit(room)
    }

    #[test]
    fn checkpoint_and_edits_share_the_exact_key_and_payload_boundary() -> io::Result<()> {
        let index = key(HOST, [7; 16], 0x0102);
        let mut image = Image::default();
        image.edit(index, Some(Arc::from([9, 8, 7])));
        let mut expected = vec![HOST];
        expected.extend_from_slice(&[7; 16]);
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 1, 2, 3, 0, 0, 0, 9, 8, 7]);
        assert_eq!(image.checkpoint(), expected);
        assert_eq!(Image::read(&expected, None)?.digest(), image.digest());
        for n in 1..expected.len() {
            assert!(Image::read(&expected[..n], None).is_err());
        }
        image.edit(DIRECTORY, Some(vec![1].into()));
        let mut next = Image::begin(Some(&image));
        next.edit(index, None);
        let deletion = next.changes(&image);
        assert_eq!(&deletion[..25], &index);
        assert_eq!(&deletion[25..], &[0; 4]);
        assert!(Image::read(&deletion, Some(&image))?.get(&index).is_none());
        assert!(Image::read(&[expected.as_slice(), &deletion].concat(), None).is_err());
        Ok(())
    }

    #[test]
    fn stationary_edits_reuse_immutable_roots_and_replay_evidence_deletion() -> io::Result<()> {
        let id = [1; 16];
        let db = MemoryDatabase::create(id, [2; 32]);
        let mut families = Families::default();
        families.register_root(&db, None).map_err(io::Error::other)?;
        let record = Arc::<[u8]>::from(&b"receipt"[..]);
        let metadata = FamilyMetadata::changes(&families, vec![1], [((id, 0), Some(record))].into());
        let before = Image::capture(&families, &[&db], &metadata, None)?;
        db.journal_baseline(Default::default());
        let (copied, detached) = families.fork_members([&db]).map_err(io::Error::other)?;
        let unchanged = FamilyMetadata::changes(&copied, vec![1], BTreeMap::new());
        assert!(Image::capture(&families, &[&detached[&id]], &unchanged, Some(&before)).is_err());
        let same = Image::capture(&copied, &[&detached[&id]], &unchanged, Some(&before))?;
        for kind in [CUT, HOST] {
            let index = key(kind, id, 0);
            assert!(!same.changed.contains(&index));
            assert!(Arc::ptr_eq(before.get(&index).unwrap(), same.get(&index).unwrap()));
        }
        let clear = FamilyMetadata::changes(&families, vec![2], [((id, 0), None)].into());
        let after = Image::capture(&families, &[&db], &clear, Some(&same))?;
        let patch = after.changes(&same);
        let replayed = Image::read(&patch, Some(&same))?;
        assert_eq!(replayed.digest(), after.digest());
        let (_, members, projection, timeline) = replayed.restore::<Standalone>()?.into_parts();
        assert_eq!(members[&id].cut(), db.cut());
        assert_eq!(projection, [2]);
        assert!(timeline.is_empty());
        assert!(Image::read(&patch, Some(&after)).is_err());
        assert!(Image::read(&patch[..patch.len()-1], Some(&same)).is_err());
        Ok(())
    }

    #[test]
    fn checkpoints_and_sparse_edits_commit_the_same_canonical_tree() -> io::Result<()> {
        let mut old = Image::default();
        let index = |at: u64| key(HOST, [255; 16], at);
        for at in (0..1024).rev() { old.edit(index(at), Some(at.to_be_bytes().to_vec().into())); }
        old.edit(index(u64::MAX), Some(Vec::new().into()));
        old.edit(DIRECTORY, Some(vec![1].into()));
        let full = Image::read(&old.checkpoint(), None)?;
        assert_eq!(old.digest(), full.digest());
        assert_eq!(old.root.as_ref().unwrap().count(&index(511), &index(768)), 258);
        let mut next = Image::begin(Some(&old));
        next.edit(index(511), Some(Vec::new().into()));
        next.edit(index(512), None);
        next.edit(index(1024), Some(vec![7].into()));
        assert_eq!(next.changed.len(), 3);
        assert!(Arc::ptr_eq(old.get(&index(510)).unwrap(), next.get(&index(510)).unwrap()));
        let replay = Image::read(&next.changes(&old), Some(&full))?;
        assert_eq!(replay.digest(), Image::read(&next.checkpoint(), None)?.digest());
        assert!(replay.get(&index(511)).unwrap().is_empty());
        assert!(replay.get(&index(512)).is_none());
        assert_eq!(old.digest(), full.digest());
        Ok(())
    }
}
