//! The checkpoint images of one log.
//!
//! An image is sealed under a key of its own. The root is a small file with the tip that the image covers, the digest of the
//! sealed image and that key, sealed under a key that the host's key gives. The checkpoint of the log signs the digest of the
//! root file. So an image is erased by removing its root, and what is left of it opens nothing.
use std::{io, sync::Arc};

use bijection_effects::Entropy;
use bytes::Bytes;
use logkeeper_contract::{BoxFuture, Checkpoint, FetchedRoot, Key32, RootBasis, RootFetch, RootLookup, RootReference, root_digest};
use parking_lot::Mutex;
use rtdb_history::decision_log::Tip;
use rtdb_value::coord::Version;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::site::{Files, Session};

const ROOT: &str = ".root";
const IMAGE: &str = ".image";
/// The root that a log is created over. No checkpoint names it.
const BIRTH: &str = "birth";

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

fn sealing(error: keyhome::Error) -> io::Error { io::Error::other(error.to_string()) }

/// A key of its own for each use of the host's key.
pub(crate) fn derived(domain: &[u8], key: &[u8; 32], id: &[u8; 16]) -> Key32 {
    let digest = Zeroizing::new(<[u8; 32]>::from(
        Sha256::new().chain_update(domain).chain_update(key).chain_update(id).finalize(),
    ));
    Key32::new(*digest)
}

/// A root in the image directory: its name, and the bytes whose digest a checkpoint signs.
#[derive(Clone)]
pub(crate) struct Root {
    pub(crate) incarnation: [u8; 16],
    name: String,
    pub(crate) bytes: Bytes,
}

fn named(root: &[u8]) -> String {
    root_digest(root).iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) struct Images {
    files: Arc<dyn Files>,
    key: Key32,
    id: [u8; 16],
    entropy: Arc<dyn Entropy>,
}

impl Images {
    pub(crate) fn new(files: Arc<dyn Files>, key: &[u8; 32], id: [u8; 16], entropy: Arc<dyn Entropy>) -> Self {
        Self { files, key: derived(b"rtdb/embedded/root-key/v1\0", key, &id), id, entropy }
    }

    fn bound(&self, domain: &[u8]) -> Vec<u8> { [domain, &self.id].concat() }

    /// Replacing the root must carry the birth even when it erases the
    /// last remaining copy of the initial image and all earlier segments.
    pub(crate) fn write(&self, current: &Root, tip: Tip, image: &[u8]) -> io::Result<Root> {
        self.write_as(None, current.incarnation, tip, image)
    }

    /// The host can reuse a database id, key and initial image. Draw the
    /// incarnation once here, independently of all three.
    pub(crate) fn write_birth(&self, tip: Tip, image: &[u8]) -> io::Result<Root> {
        let mut incarnation = [0; 16];
        self.entropy.fill_bytes(&mut incarnation).map_err(|error| io::Error::other(format!("{error:?}")))?;
        if incarnation == [0; 16] { return Err(invalid("empty log incarnation")); }
        self.write_as(Some(BIRTH), incarnation, tip, image)
    }

    fn write_as(&self, name: Option<&str>, incarnation: [u8; 16], tip: Tip, image: &[u8]) -> io::Result<Root> {
        let key = Key32::draw(self.entropy.as_ref()).map_err(|error| io::Error::other(format!("{error:?}")))?;
        let sealed = keyhome::seal(&key, &self.bound(b"rtdb/embedded/image/v1\0"), image, self.entropy.as_ref()).map_err(sealing)?;
        let mut plain = Zeroizing::new(Vec::with_capacity(Manifest::BYTES));
        plain.extend_from_slice(&incarnation);
        plain.extend_from_slice(&tip.sequence.to_be_bytes());
        plain.extend_from_slice(&tip.version.0.to_be_bytes());
        plain.extend_from_slice(&tip.ordinal.to_be_bytes());
        plain.extend_from_slice(&Sha256::digest(&sealed));
        plain.extend_from_slice(key.as_bytes());
        let bytes = Bytes::from(
            keyhome::seal(&self.key, &self.bound(b"rtdb/embedded/root/v2\0"), &plain, self.entropy.as_ref()).map_err(sealing)?,
        );
        let name = name.map_or_else(|| named(&bytes), str::to_owned);
        self.files.put(&format!("{name}{IMAGE}"), &sealed)?;
        self.files.put(&format!("{name}{ROOT}"), &bytes)?;
        Ok(Root { incarnation, name, bytes })
    }

    /// The root that `checkpoint` signs, or the one that the log starts from, with its tip and its image.
    pub(crate) fn read(&self, checkpoint: Option<&Checkpoint>) -> io::Result<(Root, Tip, Vec<u8>)> {
        let name = checkpoint.map_or_else(
            || BIRTH.to_owned(), |checkpoint| checkpoint.root.iter().map(|byte| format!("{byte:02x}")).collect(),
        );
        let bytes = Bytes::from(self.files.get(&format!("{name}{ROOT}"))?);
        if checkpoint.is_some_and(|checkpoint| root_digest(&bytes) != checkpoint.root) {
            return Err(invalid("the checkpoint signs another root"));
        }
        let plain = Zeroizing::new(
            keyhome::open(&self.key, &self.bound(b"rtdb/embedded/root/v2\0"), &bytes).map_err(sealing)?,
        );
        let manifest = Manifest::read(&plain).ok_or_else(|| invalid("invalid image root"))?;
        let sealed = self.files.get(&format!("{name}{IMAGE}"))?;
        if <[u8; 32]>::from(Sha256::digest(&sealed)) != manifest.digest { return Err(invalid("the root names another image")); }
        let image = keyhome::open(&manifest.key, &self.bound(b"rtdb/embedded/image/v1\0"), &sealed).map_err(sealing)?;
        Ok((Root { incarnation: manifest.incarnation, name, bytes }, manifest.tip, image))
    }

    pub(crate) fn lock(&self) -> io::Result<Session> { self.files.lock_images() }

    pub(crate) fn guard(&self) -> io::Result<Session> { self.files.guard_images() }

    /// Freeze the predecessor files while takeover is excluded. Never scan
    /// again after publishing the successor or retiring its log segments.
    pub(crate) fn retirement(&self, root: &Root, turn: &Session) -> io::Result<Retirement> {
        let kept = [format!("{}{ROOT}", root.name), format!("{}{IMAGE}", root.name)];
        let mut roots = Vec::new();
        let mut images = Vec::new();
        for name in self.files.names()? {
            if kept.contains(&name) { continue; }
            let file = self.files.publication_name(&name);
            let (id, entries) = if let Some(id) = file.strip_suffix(ROOT) {
                (id, &mut roots)
            } else if let Some(id) = file.strip_suffix(IMAGE) {
                (id, &mut images)
            } else {
                return Err(invalid("foreign file in checkpoint directory"));
            };
            if id != BIRTH && (id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit())) {
                return Err(invalid("foreign checkpoint name"));
            }
            entries.push(name);
        }
        roots.extend(images);
        Ok(Retirement { files: self.files.clone(), names: roots, _turn: turn.clone() })
    }
}

pub(crate) struct Retirement {
    files: Arc<dyn Files>,
    names: Vec<String>,
    _turn: Session,
}

impl Retirement {
    pub(crate) fn pending(&self) -> bool { !self.names.is_empty() }

    pub(crate) fn finish(self) -> io::Result<()> {
        for name in self.names { self.files.remove(&name)?; }
        Ok(())
    }
}

struct Manifest {
    incarnation: [u8; 16],
    tip: Tip,
    digest: [u8; 32],
    key: Key32,
}

impl Manifest {
    const BYTES: usize = 16 + 8 + 8 + 4 + 32 + 32;

    fn read(bytes: &[u8]) -> Option<Self> {
        let (incarnation, rest) = bytes.split_first_chunk::<16>()?;
        if *incarnation == [0; 16] { return None; }
        let (sequence, rest) = rest.split_first_chunk::<8>()?;
        let (version, rest) = rest.split_first_chunk::<8>()?;
        let (ordinal, rest) = rest.split_first_chunk::<4>()?;
        let (digest, key) = rest.split_first_chunk::<32>()?;
        let tip = Tip {
            sequence: u64::from_be_bytes(*sequence), version: Version(u64::from_be_bytes(*version)),
            ordinal: u32::from_be_bytes(*ordinal),
        };
        Some(Self { incarnation: *incarnation, tip, digest: *digest, key: Key32::from_slice(key)? })
    }
}

/// The roots whose bytes this opening has. The log asks for them when it checks that a checkpoint covers what it erases.
#[derive(Default)]
pub(crate) struct Roots(Mutex<Vec<FetchedRoot>>);

impl Roots {
    /// Makes `checkpoint`'s root available to `RootFetch` while keeping any earlier root until `hold` commits.
    pub(crate) fn stage(&self, root: &Root, checkpoint: &Checkpoint) {
        self.0.lock().push(FetchedRoot {
            bytes: root.bytes.clone(), db: checkpoint.db.clone(), through: checkpoint.through, chain: checkpoint.chain,
            basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
        });
    }

    /// The root of `checkpoint`, in place of every earlier one.
    pub(crate) fn hold(&self, root: &Root, checkpoint: &Checkpoint) {
        *self.0.lock() = vec![FetchedRoot {
            bytes: root.bytes.clone(), db: checkpoint.db.clone(), through: checkpoint.through, chain: checkpoint.chain,
            basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
        }];
    }
}

impl RootFetch for Roots {
    fn fetch_root<'a>(&'a self, reference: &'a RootReference) -> BoxFuture<'a, RootLookup> {
        let found = self.0.lock().iter().find(|root| root.reference().as_ref() == Some(reference)).cloned();
        Box::pin(std::future::ready(found.map_or(RootLookup::Absent, RootLookup::Found)))
    }
}

#[cfg(test)]
mod tests {
    use logkeeper::NodePorts;

    use super::*;
    use crate::site::Shelf;

    #[test]
    fn an_image_opens_through_its_own_root_only() {
        let shelf = Arc::new(Shelf::default());
        let images = |key: u8, id: u8| Images::new(shelf.clone(), &[key; 32], [id; 16], NodePorts::host().entropy);
        let ours = images(1, 1);
        let tip = Tip { sequence: 9, version: Version(4), ordinal: 2 };
        let birth = ours.write_birth(tip, b"the image").unwrap();
        let (root, found, image) = ours.read(None).unwrap();
        assert_eq!((root.bytes == birth.bytes, found, image.as_slice()), (true, tip, b"the image".as_slice()));
        assert!(images(2, 1).read(None).is_err());
        assert!(images(1, 2).read(None).is_err());

        assert_eq!(root.incarnation, birth.incarnation);
        let another = Images::new(Arc::new(Shelf::default()), &[1; 32], [1; 16], NodePorts::host().entropy);
        assert_ne!(another.write_birth(tip, b"the image").unwrap().incarnation, root.incarnation);
        let next = ours.write(&root, tip, b"the next image").unwrap();
        assert_eq!(next.incarnation, birth.incarnation);
        let plain = keyhome::open(&ours.key, &ours.bound(b"rtdb/embedded/root/v2\0"), &next.bytes).unwrap();
        assert_eq!(Manifest::read(&plain).unwrap().incarnation, birth.incarnation);
        let turn = ours.lock().unwrap();
        let retirement = ours.retirement(&next, &turn).unwrap();
        assert!(retirement.pending());
        retirement.finish().unwrap();
        assert!(!ours.retirement(&next, &turn).unwrap().pending());
        assert_eq!(shelf.names().unwrap().len(), 2);
        assert_eq!(ours.read(None).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert!(!shelf.holds(b"the image") && !shelf.holds(b"the next image"));
    }

    #[test]
    fn retirement_never_discovers_a_later_image_or_deletes_foreign_files() {
        let shelf = Arc::new(Shelf::default());
        let images = Images::new(shelf.clone(), &[1; 32], [2; 16], NodePorts::host().entropy);
        let tip = Tip::birth(Version(0));
        let turn = images.lock().unwrap();
        let birth = images.write_birth(tip, b"birth").unwrap();
        let selected = images.write(&birth, tip, b"selected").unwrap();
        let retirement = images.retirement(&selected, &turn).unwrap();
        let later = images.write(&selected, tip, b"later").unwrap();
        shelf.put("foreign.root", b"unrelated").unwrap();
        retirement.finish().unwrap();
        for suffix in [ROOT, IMAGE] {
            assert!(shelf.get(&format!("{}{suffix}", later.name)).is_ok());
        }
        assert!(images.retirement(&later, &turn).is_err());
        assert_eq!(shelf.get("foreign.root").unwrap(), b"unrelated");
    }
}
