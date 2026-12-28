//! The checkpoint images of one log.
//!
//! The log's directory seals an image and its root, each under a key of its own that only the directory has. The root is a
//! small file with the tip that the image covers and the digest of the sealed image. The checkpoint of the log signs the digest
//! of the root file, and the first segment of the log names the digest of the one that the log was created over. The log knows
//! no more of a root than that, so it is read back here before a checkpoint may erase what it covers. An image is erased when
//! the directory drops its keys, and what is left of it opens nothing.
use std::{io, sync::Arc};

use bijection_effects::Entropy;
use bytes::Bytes;
use logkeeper_contract::{Checkpoint, Digest32, root_digest};
use logkeeper_local::{PayloadError, PayloadId, SealedPayload};
use rtdb_frame_evidence::decision_log::Tip;
use rtdb_storage_encoding::coord::Version;
use rtdb_storage_encoding::ordered_hex::hex_bytes;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::{client::Client, site::{Files, Session}};
use self::images_step::Filed;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod images_step;

const ROOT: &str = ".root";
const IMAGE: &str = ".image";
/// The root that a log is created over. No checkpoint names it, and the first segment of the log has its digest.
const BIRTH: &str = "birth";

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

fn custody(error: PayloadError) -> io::Error {
    let kind = match &error {
        PayloadError::Damaged | PayloadError::Erased => io::ErrorKind::InvalidData,
        PayloadError::Full | PayloadError::Custody(_) => io::ErrorKind::Other,
    };
    io::Error::new(kind, error)
}

/// A root in the image directory: its name, and the bytes whose digest the log vouches for.
#[derive(Clone)]
pub(crate) struct Root {
    pub(crate) incarnation: [u8; 16],
    name: String,
    pub(crate) bytes: Bytes,
    /// Whose keys the directory keeps for as long as this root is the current one: its own, and its image's.
    payloads: [PayloadId; 2],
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
            Self::Checkpoint(checkpoint) => &checkpoint.opaque_root_digest,
        }
    }

    fn name(&self) -> String {
        match self {
            Self::Birth(_) => BIRTH.to_owned(),
            Self::Checkpoint(checkpoint) => hex_bytes(&checkpoint.opaque_root_digest),
        }
    }
}

/// A checkpoint whose root and image were read back from the directory. Only this one may end a segment or erase what it covers.
pub(crate) struct Proven(Checkpoint);

impl Proven {
    pub(crate) fn checkpoint(&self) -> &Checkpoint { &self.0 }
}

fn filed(file: &str) -> io::Result<Filed> {
    let (id, filed) = images_step::filed(file.strip_suffix(ROOT), file.strip_suffix(IMAGE))
        .ok_or_else(|| invalid("foreign file in checkpoint directory"))?;
    if !images_step::names_checkpoint(id == BIRTH, id.as_bytes()) { return Err(invalid("foreign checkpoint name")); }
    Ok(filed)
}

pub(crate) struct Images {
    files: Arc<dyn Files>,
    client: Client,
    id: [u8; 16],
    entropy: Arc<dyn Entropy>,
}

fn payload_id(sealed: &[u8]) -> io::Result<PayloadId> {
    PayloadId::of(sealed).ok_or_else(|| invalid("not a sealed payload"))
}

impl Images {
    pub(crate) fn new(files: Arc<dyn Files>, client: Client, id: [u8; 16], entropy: Arc<dyn Entropy>) -> Self {
        Self { files, client, id, entropy }
    }

    // The directory binds what it seals to itself. This name adds the database, and whether it is of the birth.
    fn payload_name(&self, part: Filed, birth: bool) -> String {
        let part = match part { Filed::Root => "root", Filed::Image => "image" };
        let role = if birth { "birth" } else { "checkpoint" };
        format!("rtdb/embedded/{part}/{role}/{}", hex_bytes(&self.id))
    }

    fn seal(&self, part: Filed, birth: bool, plain: Zeroizing<Vec<u8>>) -> io::Result<SealedPayload> {
        let name = self.payload_name(part, birth);
        self.client.run(move |log| async move { log.seal_payload(&name, &plain).await })?.map_err(custody)
    }

    fn unseal(&self, part: Filed, birth: bool, sealed: Bytes) -> io::Result<Zeroizing<Vec<u8>>> {
        let name = self.payload_name(part, birth);
        self.client.run(move |log| async move { log.open_payload(&name, &sealed).await })?.map_err(custody)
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
        let sealed = self.seal(Filed::Image, name.is_some(), Zeroizing::new(image.to_vec()))?;
        let plain = Zeroizing::new(images_step::manifest_bytes(
            &incarnation, &tip.sequence.to_be_bytes(), &tip.version.0.to_be_bytes(), &tip.ordinal.to_be_bytes(),
            &Sha256::digest(&sealed.bytes).into(),
        ));
        let SealedPayload { id, bytes } = self.seal(Filed::Root, name.is_some(), plain)?;
        let name = name.map_or_else(|| named(&bytes), str::to_owned);
        self.files.put(&format!("{name}{IMAGE}"), &sealed.bytes)?;
        self.files.put(&format!("{name}{ROOT}"), &bytes)?;
        Ok(Root { incarnation, name, bytes, payloads: [id, sealed.id] })
    }

    /// The root that `basis` vouches for, with its tip and its image.
    pub(crate) fn read(&self, basis: &Basis) -> io::Result<(Root, Tip, Zeroizing<Vec<u8>>)> {
        let name = basis.name();
        let (bytes, manifest) = self.open_root(&name, basis.digest())?;
        let (id, image) = self.open_image(&name, &manifest)?;
        let payloads = [payload_id(&bytes)?, id];
        Ok((Root { incarnation: manifest.incarnation, name, bytes, payloads }, manifest.tip, image))
    }

    /// Reads back what `checkpoint` names, which has to cover the log up to `tip`.
    pub(crate) fn prove(&self, checkpoint: Checkpoint, tip: Tip) -> io::Result<Proven> {
        self.read_back(&checkpoint.opaque_root_digest, tip)?;
        Ok(Proven(checkpoint))
    }

    fn read_back(&self, digest: &Digest32, tip: Tip) -> io::Result<()> {
        let name = hex_bytes(digest);
        let (_, manifest) = self.open_root(&name, digest)?;
        if manifest.tip != tip { return Err(invalid("the root covers another tip")); }
        self.sealed_image(&name, &manifest).map(drop)
    }

    fn open_root(&self, name: &str, signed: &Digest32) -> io::Result<(Bytes, Manifest)> {
        let bytes = Bytes::from(self.files.get(&format!("{name}{ROOT}"))?);
        if root_digest(&bytes) != *signed { return Err(invalid("the log vouches for another root")); }
        let plain = self.unseal(Filed::Root, name == BIRTH, bytes.clone())?;
        let manifest = Manifest::read(&plain).ok_or_else(|| invalid("invalid image root"))?;
        Ok((bytes, manifest))
    }

    fn sealed_image(&self, name: &str, manifest: &Manifest) -> io::Result<Bytes> {
        let sealed = Bytes::from(self.files.get(&format!("{name}{IMAGE}"))?);
        if <[u8; 32]>::from(Sha256::digest(&sealed)) != manifest.digest { return Err(invalid("the root names another image")); }
        Ok(sealed)
    }

    fn open_image(&self, name: &str, manifest: &Manifest) -> io::Result<(PayloadId, Zeroizing<Vec<u8>>)> {
        let sealed = self.sealed_image(name, manifest)?;
        let id = payload_id(&sealed)?;
        Ok((id, self.unseal(Filed::Image, name == BIRTH, sealed)?))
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
        Ok(Retirement {
            files: self.files.clone(), client: self.client.clone(), kept: root.payloads, names, _turn: turn.clone(),
        })
    }
}

pub(crate) struct Retirement {
    files: Arc<dyn Files>,
    client: Client,
    kept: [PayloadId; 2],
    names: Vec<String>,
    _turn: Session,
}

impl Retirement {
    pub(crate) fn pending(&self) -> bool { images_step::owes_removal(self.names.len()) }

    /// Drops the keys of every image and root but the kept ones, in one durable step. The log has to name the kept root by then.
    /// The turn excludes every other seal, so no key of an image that is still being written goes.
    pub(crate) fn drop_keys(&self) -> io::Result<()> {
        let kept = self.kept;
        self.client.run(move |log| async move { log.retain_payloads(&kept).await })?.map_err(custody)
    }

    /// Removes the captured files, after [`Self::drop_keys`].
    pub(crate) fn finish(self) -> io::Result<()> {
        for name in self.names { self.files.remove(&name)?; }
        Ok(())
    }
}

struct Manifest {
    incarnation: [u8; 16],
    tip: Tip,
    digest: [u8; 32],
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
        })
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_primitives::Key32;

    use super::*;
    use crate::{client::Opening, site::{Medium, Shelf}};

    const ID: [u8; 16] = [2; 16];

    impl Images {
        pub(crate) fn holds_key(&self, sealed: &[u8]) -> io::Result<bool> {
            let sealed = sealed.to_vec();
            match self.client.run(move |log| async move { log.open_payload("another name", &sealed).await })? {
                Ok(_) | Err(PayloadError::Damaged) => Ok(true),
                Err(PayloadError::Erased) => Ok(false),
                Err(error) => Err(custody(error)),
            }
        }

        pub(crate) fn unkept(&self, root: &Root) -> io::Result<Vec<String>> {
            let kept = [format!("{}{ROOT}", root.name), format!("{}{IMAGE}", root.name)];
            Ok(self.files.names()?.into_iter().filter(|name| !kept.contains(name)).collect())
        }
    }

    /// A shelf of images beside a log directory that seals them.
    struct Desk {
        client: Client,
        shelf: Arc<Shelf>,
        _directory: tempfile::TempDir,
    }

    impl Desk {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let medium = Medium::Directory(directory.path().join("log"));
            let client = Client::open(&medium, Key32::new([1; 32]), crate::own_installation(&ID).unwrap(),
                rtdb_effects::system::effects(), Opening::Create).unwrap();
            Self { client, shelf: Arc::default(), _directory: directory }
        }

        fn images(&self, id: [u8; 16]) -> Images {
            Images::new(self.shelf.clone(), self.client.clone(), id, rtdb_effects::system::effects().entropy().clone())
        }
    }

    fn born(root: &Root) -> Basis { Basis::Birth(root_digest(&root.bytes)) }

    #[test]
    fn another_birth_root_of_the_same_store_is_refused() {
        let desk = Desk::new();
        let images = desk.images(ID);
        let tip = Tip::birth(Version(0));
        let birth = images.write_birth(tip, b"birth").unwrap();
        assert!(images.read(&born(&birth)).is_ok());
        let substitute = images.write_birth(tip, b"birth").unwrap();
        assert_eq!(images.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::InvalidData);
        assert!(images.read(&born(&substitute)).is_ok());
    }

    #[test]
    fn an_image_opens_through_its_own_root_only() {
        let (desk, elsewhere) = (Desk::new(), Desk::new());
        let (ours, shelf) = (desk.images(ID), &desk.shelf);
        let tip = Tip { sequence: 9, version: Version(4), ordinal: 2 };
        let birth = ours.write_birth(tip, b"the image").unwrap();
        let (root, found, image) = ours.read(&born(&birth)).unwrap();
        assert_eq!((root.bytes == birth.bytes, found, image.as_slice()), (true, tip, b"the image".as_slice()));
        assert_eq!((root.incarnation, root.payloads), (birth.incarnation, birth.payloads));
        assert_eq!(desk.images([3; 16]).read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::InvalidData);
        let foreign = Images::new(shelf.clone(), elsewhere.client.clone(), ID, rtdb_effects::system::effects().entropy().clone());
        assert_eq!(foreign.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::InvalidData);
        assert_ne!(elsewhere.images(ID).write_birth(tip, b"the image").unwrap().incarnation, root.incarnation);

        let next = ours.write(&root, tip, b"the next image").unwrap();
        assert_eq!(next.incarnation, birth.incarnation);
        assert_eq!(ours.open_root(&next.name, &root_digest(&next.bytes)).unwrap().1.incarnation, birth.incarnation);
        for suffix in [ROOT, IMAGE] {
            let staged = shelf.get(&format!("{}{suffix}", next.name)).unwrap();
            shelf.put(&format!("{BIRTH}{suffix}"), &staged).unwrap();
        }
        assert!(ours.read(&born(&birth)).is_err());
        assert!(ours.read(&born(&next)).is_err());
        assert!(!shelf.holds(b"the image") && !shelf.holds(b"the next image"));
    }

    #[test]
    fn a_root_is_read_back_whole_and_at_its_own_tip() {
        let desk = Desk::new();
        let (images, shelf) = (desk.images(ID), &desk.shelf);
        let (tip, other) = (Tip::birth(Version(0)), Tip { sequence: 1, ..Tip::birth(Version(0)) });
        let birth = images.write_birth(tip, b"birth").unwrap();
        let root = images.write(&birth, tip, b"image").unwrap();
        let digest = root_digest(&root.bytes);
        images.read_back(&digest, tip).unwrap();
        assert_eq!(images.read_back(&digest, other).unwrap_err().kind(), io::ErrorKind::InvalidData);
        shelf.put(&format!("{}{IMAGE}", root.name), b"torn").unwrap();
        assert_eq!(images.read_back(&digest, tip).unwrap_err().kind(), io::ErrorKind::InvalidData);
        shelf.remove(&format!("{}{ROOT}", root.name)).unwrap();
        assert_eq!(images.read_back(&digest, tip).unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn an_erased_image_opens_nothing_before_its_files_go() {
        let desk = Desk::new();
        let (images, shelf) = (desk.images(ID), &desk.shelf);
        let tip = Tip::birth(Version(0));
        let turn = images.lock().unwrap();
        let birth = images.write_birth(tip, b"birth").unwrap();
        let next = images.write(&birth, tip, b"next").unwrap();
        let retirement = images.retirement(&next, &turn).unwrap();
        assert!(retirement.pending());
        retirement.drop_keys().unwrap();
        assert_eq!(shelf.names().unwrap().len(), 4);
        assert_eq!(images.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::InvalidData);
        let (_, manifest) = images.open_root(&next.name, &root_digest(&next.bytes)).unwrap();
        assert_eq!(images.open_image(&next.name, &manifest).unwrap().1.as_slice(), b"next");
        retirement.finish().unwrap();
        assert_eq!(shelf.names().unwrap().len(), 2);
        assert!(!images.retirement(&next, &turn).unwrap().pending());
        assert_eq!(images.read(&born(&birth)).err().unwrap().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn retirement_never_discovers_a_later_image_or_deletes_foreign_files() {
        let desk = Desk::new();
        let (images, shelf) = (desk.images(ID), &desk.shelf);
        let tip = Tip::birth(Version(0));
        let turn = images.lock().unwrap();
        let birth = images.write_birth(tip, b"birth").unwrap();
        let selected = images.write(&birth, tip, b"selected").unwrap();
        let retirement = images.retirement(&selected, &turn).unwrap();
        retirement.drop_keys().unwrap();
        let later = images.write(&selected, tip, b"later").unwrap();
        shelf.put("foreign.root", b"unrelated").unwrap();
        retirement.finish().unwrap();
        let (_, manifest) = images.open_root(&later.name, &root_digest(&later.bytes)).unwrap();
        assert_eq!(images.open_image(&later.name, &manifest).unwrap().1.as_slice(), b"later");
        assert!(images.retirement(&later, &turn).is_err());
        assert_eq!(shelf.get("foreign.root").unwrap(), b"unrelated");
    }
}
