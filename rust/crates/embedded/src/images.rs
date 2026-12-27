//! The checkpoint images of one log.
//!
//! An image is sealed under a key of its own. The root is a small file with the tip that the image covers, the digest of the
//! sealed image and that key, sealed under a key that the host's key gives. The checkpoint of the log signs the digest of the
//! root file, and the head of the log carries the digest of the one that the log was created over. So an image is erased by
//! removing its root, and what is left of it opens nothing.
use std::{io, sync::Arc};

use bijection_effects::Entropy;
use bytes::Bytes;
use logkeeper_contract::{
    BoxFuture, Checkpoint, Digest32, FetchedRoot, Key32, RootBasis, RootFetch, RootLookup, RootReference, root_digest,
};
use parking_lot::Mutex;
use rtdb_history::decision_log::Tip;
use rtdb_value::{coord::Version, ordered_hex::hex_bytes};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::site::{Files, Session};
use self::images_step::Filed;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod images_step;

const ROOT: &str = ".root";
const IMAGE: &str = ".image";
/// The root that a log is created over. No checkpoint names it, and the annex of the head has its digest.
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

/// A root in the image directory: its name, and the bytes whose digest the log vouches for.
#[derive(Clone)]
pub(crate) struct Root {
    pub(crate) incarnation: [u8; 16],
    name: String,
    pub(crate) bytes: Bytes,
}

fn named(root: &[u8]) -> String { hex_bytes(&root_digest(root)) }

/// What the log says of the root that its oldest segment starts from.
pub(crate) enum Basis {
    /// The digest of the root that the log was created over.
    Birth(Digest32),
    Checkpoint(Box<Checkpoint>),
}

impl Basis {
    pub(crate) fn checkpoint(&self) -> Option<&Checkpoint> {
        match self {
            Self::Birth(_) => None,
            Self::Checkpoint(checkpoint) => Some(checkpoint),
        }
    }

    fn digest(&self) -> &Digest32 {
        match self {
            Self::Birth(digest) => digest,
            Self::Checkpoint(checkpoint) => &checkpoint.root,
        }
    }

    fn name(&self) -> String {
        match self {
            Self::Birth(_) => BIRTH.to_owned(),
            Self::Checkpoint(checkpoint) => hex_bytes(&checkpoint.root),
        }
    }
}

fn filed(file: &str) -> io::Result<Filed> {
    let (id, filed) = images_step::filed(file.strip_suffix(ROOT), file.strip_suffix(IMAGE))
        .ok_or_else(|| invalid("foreign file in checkpoint directory"))?;
    if !images_step::names_checkpoint(id == BIRTH, id.as_bytes()) { return Err(invalid("foreign checkpoint name")); }
    Ok(filed)
}

pub(crate) struct Images {
    files: Arc<dyn Files>,
    key: Key32,
    id: [u8; 16],
    store: [u8; 16],
    entropy: Arc<dyn Entropy>,
}

impl Images {
    pub(crate) fn new(
        files: Arc<dyn Files>, key: &[u8; 32], id: [u8; 16], store: [u8; 16], entropy: Arc<dyn Entropy>,
    ) -> Self {
        Self { files, key: derived(b"rtdb/embedded/root-key/v1\0", key, &id), id, store, entropy }
    }

    // A sealed file names the store and whether it is of the birth, so it opens in no other place.
    fn bound(&self, domain: &[u8], birth: bool) -> Vec<u8> {
        [domain, &self.id, &self.store, &[u8::from(birth)]].concat()
    }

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
        if !images_step::names_log(&incarnation) { return Err(invalid("empty log incarnation")); }
        self.write_as(Some(BIRTH), incarnation, tip, image)
    }

    fn write_as(&self, name: Option<&str>, incarnation: [u8; 16], tip: Tip, image: &[u8]) -> io::Result<Root> {
        let key = Key32::draw(self.entropy.as_ref()).map_err(|error| io::Error::other(format!("{error:?}")))?;
        let context = self.bound(b"rtdb/embedded/image/v2\0", name.is_some());
        let sealed = keyhome::seal(&key, &context, image, self.entropy.as_ref()).map_err(sealing)?;
        let plain = Zeroizing::new(images_step::manifest_bytes(
            &incarnation, &tip.sequence.to_be_bytes(), &tip.version.0.to_be_bytes(), &tip.ordinal.to_be_bytes(),
            &Sha256::digest(&sealed).into(), key.as_bytes(),
        ));
        let context = self.bound(b"rtdb/embedded/root/v3\0", name.is_some());
        let bytes = Bytes::from(keyhome::seal(&self.key, &context, &plain, self.entropy.as_ref()).map_err(sealing)?);
        let name = name.map_or_else(|| named(&bytes), str::to_owned);
        self.files.put(&format!("{name}{IMAGE}"), &sealed)?;
        self.files.put(&format!("{name}{ROOT}"), &bytes)?;
        Ok(Root { incarnation, name, bytes })
    }

    /// The root that `basis` vouches for, with its tip and its image.
    pub(crate) fn read(&self, basis: &Basis) -> io::Result<(Root, Tip, Zeroizing<Vec<u8>>)> {
        let name = basis.name();
        let (bytes, manifest) = self.open_root(&name, basis.digest())?;
        let image = self.open_image(&name, &manifest)?;
        Ok((Root { incarnation: manifest.incarnation, name, bytes }, manifest.tip, image))
    }

    fn open_root(&self, name: &str, signed: &Digest32) -> io::Result<(Bytes, Manifest)> {
        let bytes = Bytes::from(self.files.get(&format!("{name}{ROOT}"))?);
        if root_digest(&bytes) != *signed { return Err(invalid("the log vouches for another root")); }
        let context = self.bound(b"rtdb/embedded/root/v3\0", name == BIRTH);
        let plain = Zeroizing::new(keyhome::open(&self.key, &context, &bytes).map_err(sealing)?);
        let manifest = Manifest::read(&plain).ok_or_else(|| invalid("invalid image root"))?;
        Ok((bytes, manifest))
    }

    fn open_image(&self, name: &str, manifest: &Manifest) -> io::Result<Zeroizing<Vec<u8>>> {
        let sealed = self.files.get(&format!("{name}{IMAGE}"))?;
        if <[u8; 32]>::from(Sha256::digest(&sealed)) != manifest.digest { return Err(invalid("the root names another image")); }
        let context = self.bound(b"rtdb/embedded/image/v2\0", name == BIRTH);
        keyhome::open(&manifest.key, &context, &sealed).map(Zeroizing::new).map_err(sealing)
    }

    pub(crate) fn lock(&self) -> io::Result<Session> { self.files.lock_images() }

    pub(crate) fn guard(&self) -> io::Result<Session> { self.files.guard_images() }

    /// Freeze the predecessor files while takeover is excluded. Never scan
    /// again after publishing the successor or retiring its log segments.
    pub(crate) fn retirement(&self, root: &Root, turn: &Session) -> io::Result<Retirement> {
        let (kept_root, kept_image) = (format!("{}{ROOT}", root.name), format!("{}{IMAGE}", root.name));
        let mut roots = Vec::new();
        let mut images = Vec::new();
        for name in self.files.names()? {
            if !images_step::is_left(name == kept_root, name == kept_image) { continue; }
            match filed(self.files.publication_name(&name))? {
                Filed::Root => roots.push(name),
                Filed::Image => images.push(name),
            }
        }
        let names = images_step::roots_first(roots, images);
        Ok(Retirement { files: self.files.clone(), names, _turn: turn.clone() })
    }
}

pub(crate) struct Retirement {
    files: Arc<dyn Files>,
    names: Vec<String>,
    _turn: Session,
}

impl Retirement {
    pub(crate) fn pending(&self) -> bool { images_step::owes_removal(self.names.len()) }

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
    fn read(bytes: &[u8]) -> Option<Self> {
        let fields = images_step::manifest_fields(bytes)?;
        let tip = Tip {
            sequence: u64::from_be_bytes(*fields.sequence.first_chunk::<8>()?),
            version: Version(u64::from_be_bytes(*fields.version.first_chunk::<8>()?)),
            ordinal: u32::from_be_bytes(*fields.ordinal.first_chunk::<4>()?),
        };
        Some(Self {
            incarnation: *fields.incarnation.first_chunk::<16>()?, tip, digest: *fields.digest.first_chunk::<32>()?,
            key: Key32::from_slice(fields.key)?,
        })
    }
}

fn fetched(root: &Root, checkpoint: &Checkpoint) -> FetchedRoot {
    FetchedRoot {
        bytes: root.bytes.clone(), db: checkpoint.db.clone(), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    }
}

/// The roots whose bytes this opening has. The log asks for them when it checks that a checkpoint covers what it erases.
#[derive(Default)]
pub(crate) struct Roots(Mutex<Vec<FetchedRoot>>);

impl Roots {
    /// Makes `checkpoint`'s root available to `RootFetch` while keeping any earlier root until `hold` commits.
    pub(crate) fn stage(&self, root: &Root, checkpoint: &Checkpoint) {
        self.0.lock().push(fetched(root, checkpoint));
    }

    /// The root of `checkpoint`, in place of every earlier one.
    pub(crate) fn hold(&self, root: &Root, checkpoint: &Checkpoint) {
        *self.0.lock() = vec![fetched(root, checkpoint)];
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

    fn born(root: &Root) -> Basis { Basis::Birth(root_digest(&root.bytes)) }

    #[test]
    fn another_birth_root_of_the_same_store_is_refused() {
        let images = Images::new(Arc::new(Shelf::default()), &[1; 32], [2; 16], [3; 16], NodePorts::host().entropy);
        let tip = Tip::birth(Version(0));
        let birth = images.write_birth(tip, b"birth").unwrap();
        assert!(images.read(&born(&birth)).is_ok());
        let substitute = images.write_birth(tip, b"birth").unwrap();
        assert_eq!(images.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::InvalidData);
        assert!(images.read(&born(&substitute)).is_ok());
    }

    #[test]
    fn an_image_opens_through_its_own_root_only() {
        let shelf = Arc::new(Shelf::default());
        let images = |key: u8, id: u8| Images::new(shelf.clone(), &[key; 32], [id; 16], [3; 16], NodePorts::host().entropy);
        let ours = images(1, 1);
        let tip = Tip { sequence: 9, version: Version(4), ordinal: 2 };
        let birth = ours.write_birth(tip, b"the image").unwrap();
        let (root, found, image) = ours.read(&born(&birth)).unwrap();
        assert_eq!((root.bytes == birth.bytes, found, image.as_slice()), (true, tip, b"the image".as_slice()));
        assert!(images(2, 1).read(&born(&birth)).is_err());
        assert!(images(1, 2).read(&born(&birth)).is_err());

        assert_eq!(root.incarnation, birth.incarnation);
        let another = Images::new(Arc::new(Shelf::default()), &[1; 32], [1; 16], [4; 16], NodePorts::host().entropy);
        assert_ne!(another.write_birth(tip, b"the image").unwrap().incarnation, root.incarnation);
        let next = ours.write(&root, tip, b"the next image").unwrap();
        assert_eq!(next.incarnation, birth.incarnation);
        let plain = keyhome::open(&ours.key, &ours.bound(b"rtdb/embedded/root/v3\0", false), &next.bytes).unwrap();
        assert_eq!(Manifest::read(&plain).unwrap().incarnation, birth.incarnation);
        for suffix in [ROOT, IMAGE] {
            let staged = shelf.get(&format!("{}{suffix}", next.name)).unwrap();
            shelf.put(&format!("{BIRTH}{suffix}"), &staged).unwrap();
        }
        assert!(ours.read(&born(&birth)).is_err());
        assert!(ours.read(&born(&next)).is_err());
        let turn = ours.lock().unwrap();
        let retirement = ours.retirement(&next, &turn).unwrap();
        assert!(retirement.pending());
        retirement.finish().unwrap();
        assert!(!ours.retirement(&next, &turn).unwrap().pending());
        assert_eq!(shelf.names().unwrap().len(), 2);
        assert_eq!(ours.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert!(!shelf.holds(b"the image") && !shelf.holds(b"the next image"));
    }

    #[test]
    fn retirement_never_discovers_a_later_image_or_deletes_foreign_files() {
        let shelf = Arc::new(Shelf::default());
        let images = Images::new(shelf.clone(), &[1; 32], [2; 16], [3; 16], NodePorts::host().entropy);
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
