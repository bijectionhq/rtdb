//! The journal authenticates the manifest as a unit. Each record can be
//! retained independently. Only a checkpoint materializes them together.
use std::{collections::BTreeMap, io, sync::Arc};

use bincode::Options;
use rtdb_value::{codec::{CanonicalCodec, Committed}, framing::Framing};
use sha2::{Digest as _, Sha256};

use crate::durable::stored::FamilyRecordHeader;
use crate::memory::family::image::HistoryRoot;
use super::{Families, FamilyMetadata, Id, Members, MemoryDatabase, Opening, Roster, delta, family_step, invalid, journal::IMAGE_LIMIT};

type Digest = [u8; 32];
type Key = [u8; 25];
const DIRECTORY: Key = [0; 25];
const CONTROL: u8 = 1;
const CUT: u8 = 2;
const HOST: u8 = 3;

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

#[derive(Clone)]
struct Part {
    bytes: Arc<[u8]>,
    digest: Digest,
    root: Option<HistoryRoot>,
}

impl Part {
    fn new(bytes: Arc<[u8]>) -> Self {
        Self { digest: Sha256::digest(&*bytes).into(), bytes, root: None }
    }
}

#[derive(Default, Clone)]
pub(super) struct Image(BTreeMap<Key, Part>);

impl Image {
    pub(super) fn capture(
        families: &Families, members: &[&MemoryDatabase], metadata: &FamilyMetadata, previous: Option<&Self>,
    ) -> io::Result<Self> {
        let keys: Opening = members.iter().map(|db| db.family_opening()).collect();
        require!(family_step::roster_is_whole(members.len(), keys.len(), families.len()), "incomplete family roster");
        let mut controls = BTreeMap::new();
        let directory = match family_step::roster_form(keys.len()) {
            Roster::Directory => families.snapshot(),
            Roster::Members => families.journal_controls(members, &mut controls),
        }.map_err(io::Error::other)?;
        let envelope = bincode::DefaultOptions::new().with_fixint_encoding().with_limit(IMAGE_LIMIT as u64)
            .serialize(&(&keys, directory, &metadata.directory)).map_err(|_| invalid("oversize family directory"))?;
        let mut parts = BTreeMap::new();
        parts.insert(DIRECTORY, Part::new(envelope.into()));
        for (id, bytes) in controls {
            parts.insert(key(CONTROL, id, 0), Part::new(bytes.into()));
        }
        for (&(id, at), bytes) in &metadata.timeline {
            require!(keys.contains_key(&id), "host evidence outside roster");
            let index = key(HOST, id, at);
            let held = previous.and_then(|image| image.0.get(&index))
                .filter(|prior| Arc::ptr_eq(&prior.bytes, bytes));
            parts.insert(index, held.cloned().unwrap_or_else(|| Part::new(bytes.clone())));
        }
        for db in members {
            let id = db.cut().basis.database_id();
            let mut expected = db.retained_floor().0;
            for (at, root) in db.history_roots() {
                require!(at == expected, "noncontiguous family history");
                expected = at.saturating_add(1);
                let index = key(CUT, id, at);
                let held = previous.and_then(|image| image.0.get(&index))
                    .filter(|prior| prior.root.as_ref().is_some_and(|prior| root.same(prior)));
                let part = match held {
                    Some(part) => part.clone(),
                    None => {
                        let mut part = Part::new(root.encode().map_err(io::Error::other)?.into());
                        part.root = Some(root);
                        part
                    }
                };
                parts.insert(index, part);
            }
            require!(parts.contains_key(&key(CUT, id, db.cut().basis.position())), "missing family head");
        }
        let image = Self(parts);
        image.bound()?;
        Ok(image)
    }

    /// The opener recovers opaque host evidence and uses the ordinary
    /// family decoder to validate the ledger, leases and every native cut.
    pub(super) fn restore(&mut self) -> io::Result<(Families, Members, FamilyMetadata)> {
        let bytes = &self.0.get(&DIRECTORY).ok_or_else(|| invalid("missing family directory"))?.bytes;
        let (keys, directory, projection): (Opening, Vec<u8>, Vec<u8>) =
            bincode::DefaultOptions::new().with_fixint_encoding().with_limit(bytes.len() as u64).reject_trailing_bytes()
                .deserialize(bytes).map_err(|_| invalid("invalid family directory"))?;
        let mut metadata = FamilyMetadata { directory: projection, ..FamilyMetadata::default() };
        let mut records = BTreeMap::new();
        let mut cuts = 0usize;
        for (index, part) in &self.0 {
            if *index == DIRECTORY { continue; }
            let mut id = [0; 16];
            id.copy_from_slice(&index[1..17]);
            require!(keys.contains_key(&id), "record outside family roster");
            let at = u64::from_be_bytes(index[17..].try_into().expect("fixed record key"));
            match index[0] {
                CONTROL if at == 0 => { records.insert(id, part.bytes.to_vec()); }
                CUT => {
                    let record = records.get_mut(&id).ok_or_else(|| invalid("cut without controls"))?;
                    record.extend_from_slice(&part.bytes);
                    cuts += 1;
                }
                HOST => { metadata.timeline.insert((id, at), part.bytes.clone()); }
                _ => return Err(invalid("unknown family record")),
            }
        }
        let (families, members) = match family_step::roster_form(keys.len()) {
            Roster::Directory => {
                let families = Families::reopen(&directory).map_err(io::Error::other)?;
                require!(family_step::needs_no_key(families.len()), "missing member tokens");
                (families, BTreeMap::new())
            }
            Roster::Members => Families::from_journal(&keys, &directory, records).map_err(io::Error::other)?,
        };
        for (&id, db) in &members {
            for (at, root) in db.history_roots() {
                let part = self.0.get_mut(&key(CUT, id, at)).ok_or_else(|| invalid("misplaced history record"))?;
                // Reopening may shed ended rows at the retained floor. Such
                // a root must publish its new encoding at the next turn.
                if root.encode().map_err(io::Error::other)?.as_slice() == &*part.bytes {
                    part.root = Some(root);
                }
                cuts -= 1;
            }
        }
        require!(cuts == 0, "orphan family cut");
        Ok((families, members, metadata))
    }

    fn bound(&self) -> io::Result<()> {
        let mut room = IMAGE_LIMIT;
        for part in self.0.values() {
            room = family_step::manifest_space(room, part.bytes.len()).ok_or_else(|| invalid("oversize family image"))?;
        }
        Ok(())
    }

    pub(super) fn digest(&self) -> Digest {
        let mut hash = Sha256::new();
        for (index, part) in &self.0 {
            hash.update(index);
            hash.update(part.digest);
        }
        hash.finalize().into()
    }

    pub(super) fn checkpoint(&self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        for (index, part) in &self.0 {
            append_record(&mut bytes, *index, &part.bytes);
        }
        bytes.into_bytes()
    }

    /// A zero-length change drops a record. Even the delta for a present
    /// empty record starts with its four-byte decoded size.
    pub(super) fn changes(&self, before: &Self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        let keys = self.0.keys().chain(before.0.keys()).collect::<std::collections::BTreeSet<_>>();
        for index in keys {
            let prior = before.0.get(index);
            let change = match self.0.get(index) {
                Some(part) => {
                    if prior.is_some_and(|old| part.digest == old.digest) { continue; }
                    delta::encode(prior.map_or(&[][..], |p| &*p.bytes), &part.bytes)
                }
                None => Vec::new(),
            };
            append_record(&mut bytes, *index, &change);
        }
        bytes.into_bytes()
    }

    pub(super) fn read(mut bytes: &[u8], previous: Option<&Self>) -> io::Result<Self> {
        let mut image = previous.cloned().unwrap_or_default();
        let mut prior = None;
        let mut room = IMAGE_LIMIT;
        while !bytes.is_empty() {
            let next = bytes.first_chunk::<25>().ok_or_else(|| invalid("short family record key"))?;
            require!(prior.is_none_or(|old| old < next), "family records out of order");
            prior = Some(next);
            let (FamilyRecordHeader { index, size }, rest) = FamilyRecordHeader::restore(bytes)
                .map_err(|_| invalid("short family record length"))?;
            let (body, rest) = rest.split_at_checked(u32::from_le_bytes(size) as usize).ok_or_else(|| invalid("short family record"))?;
            bytes = rest;
            if family_step::drops_record(previous.is_some(), body.len()) {
                require!(image.0.remove(&index).is_some(), "missing removed family record");
                continue;
            }
            let available = family_step::manifest_space(room, 0).ok_or_else(|| invalid("too many family records"))?;
            let data = if let Some(old) = previous {
                delta::apply(old.0.get(&index).map_or(&[][..], |p| &*p.bytes), body, available)?
            } else {
                body.to_vec()
            };
            room = family_step::manifest_space(room, data.len()).ok_or_else(|| invalid("oversize family record"))?;
            image.0.insert(index, Part::new(data.into()));
        }
        image.bound()?;
        Ok(image)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_checkpoint_record_survives_replacement_until_an_explicit_deletion() -> io::Result<()> {
        let index = key(HOST, [8; 16], 42);
        let mut present = Image::default();
        present.0.insert(index, Part::new(Arc::from([])));
        let checkpoint = present.checkpoint();
        assert_eq!(checkpoint.len(), 29);
        assert!(Image::read(&checkpoint, None)?.0[&index].bytes.is_empty());
        let absent = Image::default();
        let edit = present.changes(&absent);
        assert_eq!(edit.len(), 29 + 4);
        let replayed = Image::read(&edit, Some(&absent))?;
        assert!(replayed.0[&index].bytes.is_empty());
        let deletion = absent.changes(&replayed);
        assert_eq!(deletion, checkpoint);
        assert!(Image::read(&deletion, Some(&replayed))?.0.is_empty());
        assert!(Image::read(&deletion, Some(&absent)).is_err());
        Ok(())
    }

    #[test]
    fn checkpoint_and_edits_share_the_exact_key_and_payload_boundary() -> io::Result<()> {
        let index = key(HOST, [7; 16], 0x0102);
        let mut image = Image::default();
        image.0.insert(index, Part::new(Arc::from([9, 8, 7])));
        let mut expected = vec![HOST];
        expected.extend_from_slice(&[7; 16]);
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 1, 2, 3, 0, 0, 0, 9, 8, 7]);
        assert_eq!(image.checkpoint(), expected);
        assert_eq!(Image::read(&expected, None)?.digest(), image.digest());
        for n in 1..expected.len() {
            assert!(Image::read(&expected[..n], None).is_err());
        }
        let deletion = Image::default().changes(&image);
        assert_eq!(&deletion[..25], &index);
        assert_eq!(&deletion[25..], &[0; 4]);
        assert!(Image::read(&deletion, Some(&image))?.0.is_empty());
        assert!(Image::read(&[expected.as_slice(), &deletion].concat(), None).is_err());
        Ok(())
    }

    #[test]
    fn stationary_edits_reuse_immutable_roots_and_replay_evidence_deletion() -> io::Result<()> {
        let id = [1; 16];
        let db = MemoryDatabase::create(id, [2; 32]);
        let mut families = Families::default();
        families.register_root(&db).map_err(io::Error::other)?;
        let record = Arc::<[u8]>::from(&b"receipt"[..]);
        let metadata = FamilyMetadata::capture(&families, vec![1], [((id, 0), record)].into());
        let before = Image::capture(&families, &[&db], &metadata, None)?;
        let detached = db.fork_snapshot();
        let same = Image::capture(&families, &[&detached], &metadata, Some(&before))?;
        for kind in [CUT, HOST] {
            let index = key(kind, id, 0);
            assert!(Arc::ptr_eq(&before.0[&index].bytes, &same.0[&index].bytes));
        }
        let clear = FamilyMetadata::capture(&families, vec![2], BTreeMap::new());
        let after = Image::capture(&families, &[&db], &clear, Some(&same))?;
        let patch = after.changes(&same);
        let mut replayed = Image::read(&patch, Some(&same))?;
        assert_eq!(replayed.digest(), after.digest());
        let (_, members, projection) = replayed.restore()?;
        assert_eq!(members[&id].cut(), db.cut());
        assert_eq!(projection.directory, [2]);
        assert!(projection.timeline.is_empty());
        assert!(Image::read(&patch, Some(&after)).is_err());
        assert!(Image::read(&patch[..patch.len()-1], Some(&same)).is_err());
        Ok(())
    }
}
