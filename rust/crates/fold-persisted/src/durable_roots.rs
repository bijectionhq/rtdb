//! Root objects and the root that a head names (SPEC r4 §3.1, §6.1, §9 Q16 and Q17).
//!
//! Writer roots sort by position and publishing epoch. The last part of the name holds the digest of the catalog the root
//! publishes, then the digest of the complete object. The register names a root by its position and catalog, so the
//! collector and a recovery know which root an object holds before they read it, and also when it cannot be read.
//! A birth root's name is fixed, so its object ends with a digest over the database and the framed object
//! ([`RootObject::encode_birth`]).
//! A self-roll can certify the same root under a different checkpoint at the same position in the same epoch.
//! A lookup resolves the digest its checkpoint or publication names ([`RootNamed`]).
//! A root carries the position its image is exact at and the last masking position at or below it, from which the next
//! segment's genesis takes its `masking_base`, and the database's fork depth, which no other record keeps once a fork
//! child has a root of its own.
//! Every root names its `RootBasis` (IDEAL §0.2): a flush root the `Committed` checkpoint its writer took at its
//! `through`, a parked root the checkpoint of the fence under it, an empty database's birth root `Empty`, or a fork
//! child's `Fork` over its parent's checkpoint.
//! A checkpoint names its root by digest, so the
//! basis is kept beside the root bytes in the root object rather than inside them ([`RootObject`]), and the history's
//! chain digest at the root's `through` is the basis's.
//! A head names a root by its cut and digest and holds none of its bytes. [`fetch`] is the one way from there to the bytes,
//! and it checks the object before it gives them.
//! A birth root, an empty database's or a fork child's `ForkRoot`, is its root object at key position zero, written
//! before its head exists.
//! A fork child has a log of its own, which begins at position one. Its versions go on above those of the parent
//! publication that it inherits ([`ForkRoot::line`]).
//! A regional replacement's birth root, `Imported`, is on `Empty` at position zero: it names the certified image binding
//! it was born under in place of a source checkpoint, which the replacement Cell never holds, and the replacement's own
//! catalog at the certified cut, which its aligned stream continues ([`ImportedRoot`]).

use rtdb_lineage::lineage::{BornOn, Inherits, NamedRoot};
use rtdb_unit_store::unit_store::UnitStore;
pub mod fetch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_order;
mod basis_codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_catalog;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod object_frame;
pub mod publication;
pub mod retained;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_choice;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_identity;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roots_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod durable_roots_w33_step;
pub mod staged_selection;
mod stored;

pub use fetch::{ParentRoots, StoredRoots};

use birth_order::{Attempt, Done, Step};
use birth_step::{Begins, Birth, Descent, Family, Named, Stray, family_of};
use fork_catalog::{CatalogFacts, CutFacts, Point, SharedFacts, Unsound};
use object_frame::Unframed;
use root_choice::{Found, OwnedRoot, RootSearch, Standing, newest_owned};
use root_evidence::{
    Beside, Borrows, Files, Listed, Read, beside, borrows, carries, forks_at, hands_on, inherits_birth, is_kept, listed, ordered,
    still_owned,
};
use root_identity::{
    Held, Import, Misfiled, ReadTime, genesis_cap, is_parent_root, misfiled, owned_by, reads_as_of, stands_as, window_admitted,
};
use root_layout::Marks;
use rtdb_store::ObjectRead;
use std::collections::BTreeSet;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use rtdb_value::census::CensusRegister;
use rtdb_domain::names::CellName;
use rtdb_history::history_pin::MAX_HISTORY_WINDOW;
use rtdb_history::lineage::{AudienceDigest, BirthStatement, BirthTerms, LineagePolicy};
use rtdb_unit_store::passthrough::{Passthrough, root_name::{self, RootName}};
use rtdb_blob::key::ObjectKey;
use rtdb_log::physical::{Checkpoint, Digest32, Lsn, SealedCut, digest_eq, root_digest};
use rtdb_log::{RootBasis, Witnessed};
use rtdb_reclaim_ledger::collection::RootRegister;
use rtdb_value::codec::{CanonicalCodec as _, image};
use rtdb_value::{byte_reader::Reader, schema::Schema as _};
use {rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_value::hash::Digest, rtdb_catalog::publish::RootPublish};
use rtdb_keys::family_head::recovery::{family_state::FamilyEraseEffect, image::{AppliedClosure, CertifiedImage, ImageBinding}};
use uuid::Uuid;
use crate::history::{HeadWitness, inherited_bound};

/// The format of a root's reference bytes (L8). Format 1 carried no fork depth and no fork cut; format 2 no birth
/// history window; format 4 a log chain digest, which the head's `RootBasis` now carries instead; format 5 a fork root
/// with neither the parent root's digest nor the last masking position at the cut; format 6 a fork root whose log
/// continued from the root it inherits; format 7 a fork root naming the parent root and position its log continued
/// after, which its `RootBasis::Fork` now names alone. Format 8 had only shared fork roots, and format 9 omitted the
/// selection from filtered fork roots; format 17 omitted the independent fork birth timestamp.
/// Format 18 carried the retired application history label on empty roots.
/// Format 19 named no fold encoder on empty and fork roots, whose bodies hold no publication to name it.
/// Format 21 carried no birth statement on birth roots. Its first roots were also named without the catalog they publish,
/// with birth objects that ended in no digest: a head holding one would open over objects that no listing finds.
/// Format 22 carried no audience digest on birth roots.
/// In format 23 the log of a fork child went on from its parent's position, and a projected catalog was named there.
/// An imported birth root is a kind of its own, so adding it changed no other kind's bytes.
/// So is the prefix of a root or fork root whose database still owes family erases: a root that owes none keeps its bytes.
const FORMAT: u8 = root_layout::FORMAT;

const EMPTY: u8 = 0;
// Tag 1 lacked the certified root-history checkpoint.
const ROOT: u8 = 8;
const FORK: u8 = 2;
// Tag 3 (COVERED_BIRTH) is retired.
const IMPORTED: u8 = 5;
const OWING: u8 = 6;

/// A root: the catalog its `publish` names, exact at `through`, with `last_masking` the newest masking position at or
/// below `through`, of a database `depth` forks deep.
/// `owed` holds the family erases the database was born owing and had not resolved at `through`
/// ([`ImportedRoot::owed`]). A root carries some where its cut lies below their resolution: one cut with no writer
/// seated, by a boundary recovery or by a restore of a parked database, or the boundary root of a writer's own segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef {
    pub history: rtdb_reclaim_ledger::root_history::RootCheckpoint,
    pub root_publish: RootPublish,
    pub through: Lsn,
    pub last_masking: Lsn,
    pub depth: u32,
    pub owed: Vec<AppliedClosure>,
}

/// The parent's held cut a fork child opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCut {
    Head,
    Exact { position: u64, time: Timestamp, cap: Option<Timestamp>, valid_time: Option<Timestamp> },
    /// A loss successor of `lost`: it stays parked until `lost`'s checked `End` names it as its lost successor.
    /// `lost` is the parent when the successor forks the lost database's checkpoint, and the lost fork child when it
    /// inherits that child's fork root.
    DeclaredLoss { lost: Uuid, inherited: Option<InheritedCut> },
}

/// The exact selection over an unprojected parent checkpoint, independent of the immediate loss predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InheritedCut {
    pub position: u64,
    pub time: Timestamp,
    pub cap: Option<Timestamp>,
    pub valid_time: Option<Timestamp>,
}

impl ForkCut {
    pub fn exact(self) -> Option<InheritedCut> {
        match self {
            Self::Exact { position, time, cap, valid_time } => Some(InheritedCut { position, time, cap, valid_time }),
            Self::DeclaredLoss { inherited, .. } => inherited,
            Self::Head => None,
        }
    }
}

fn unsound_catalog(why: Unsound) -> Anomaly {
    malformed(match why {
        Unsound::Frontier => "a fork root's version lies below its log position or below the cut that the child reads",
        Unsound::InheritedLoss => "An inherited loss cut requires an unprojected fork of another database",
        Unsound::FilteredCut => "The filtered catalog disagrees with the exact parent cut",
        Unsound::SharedCatalog => "a capped shared fork must name its recorded catalog at the cap",
    })
}

/// A fork child's root: `parent`'s publication at `at` with top-page digest `root`, which the child inherits, read as of
/// its `cut`. The child's `RootBasis::Fork` names the checkpoint of the parent root object holding that publication, which
/// ends at `at`. The child's own log begins at position one, whatever `at` is.
/// `depth` counts the inherited chain before any projection into a child-owned catalog.
/// `window` is the history window the creator chose for the child.
/// `owed` holds the family erases the parent root it inherits still owed ([`RootRef::owed`]): the child holds them from
/// its birth and resolves each in its own history, as the parent would have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkRoot {
    pub parent: Uuid,
    /// Where the inherited root lies in the log of the PARENT. It names the parent's catalog and cut, and no position of
    /// the child.
    pub at: u64,
    /// The version the inherited root covers, which the child's own line of versions follows. It differs from `at` where
    /// the parent is itself a fork or an import.
    pub frontier: Version,
    pub root: Digest,
    pub cut: ForkCut,
    pub depth: u32,
    pub window: Duration,
    pub birth_time: Timestamp,
    /// What the child's first writer signs in its birth. A loss successor keeps it.
    pub terms: BirthTerms,
    pub filtered: Option<FilteredFork>,
    pub shared: Option<CappedFork>,
    pub owed: Vec<AppliedClosure>,
    pub custody_edep: Option<u64>,
    /// Monotone keeper-witnessed lower bound carried across the fork so expiry never reverses
    /// even when the fork adopts an older historical root or projects a filtered catalog.
    pub witnessed_floor: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CappedFork {
    pub owner: Uuid,
    pub digest: Digest,
    pub time: Timestamp,
}

/// The projected catalog and the exact cut it reads. The bytes of the parent's root stay readable here after its
/// catalog has been collected. A declared-loss successor keeps the same projected catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilteredFork {
    pub owner: Uuid,
    pub digest: Digest,
    pub position: u64,
    pub time: Timestamp,
    pub filter_digest: Digest,
    /// The selection, sealed under the key of the birth record of `owner`, which only the first writer of `owner` opens.
    /// Empty in the root of a loss successor: nobody opens it there, and the key belongs to the lost database.
    pub sealed_filter: Bytes,
    pub parent_root: Bytes,
}

impl ForkRoot {
    fn manifest_birth(&self, version: Version) -> rtdb_lineage::lineage::Birth {
        let time = self.filtered.as_ref().map(|image| image.time)
            .or_else(|| self.cut.exact().map(|cut| cut.time)).or_else(|| self.as_of());
        rtdb_lineage::lineage::Birth::fork(version.0, time.map(|time| time.0), self.valid_time().map(|time| time.0))
    }

    fn loss_cut(&self, lost: Uuid) -> ForkCut {
        let inherited = if fork_catalog::hands_on_cut(self.catalog_facts()) { self.cut.exact() } else { None };
        ForkCut::DeclaredLoss { lost, inherited }
    }

    /// This root as the birth of the successor of `lost`, which was itself born on it.
    fn after_loss(mut self, lost: Uuid) -> Self {
        self.cut = self.loss_cut(lost);
        if let Some(image) = &mut self.filtered { image.sealed_filter = Bytes::new(); }
        self
    }

    pub fn filtered_child(&self, parent: Uuid, child: Uuid) -> Option<&FilteredFork> {
        root_evidence::filtered_birth(
            self.parent.as_u128(), parent.as_u128(), child.as_u128(),
            self.filtered.as_ref().map(|birth| (birth.owner.as_u128(), birth)),
        )
    }
}


impl ForkRoot {
    /// The line of a child born on this root: its log begins at one and its versions follow `frontier`.
    pub fn line(&self) -> Result<rtdb_history::frame_header::FrameCoordinates> {
        rtdb_history::frame_header::FrameCoordinates::aligned_at(Lsn(0), self.frontier)
    }

    /// Where the birth record of a child born on this root is sealed, and with it the child's staged selection.
    pub fn birth_address(&self) -> Result<rtdb_history::frame_header::FrameAddress> {
        self.line()?.address(Lsn(1))
    }

    /// The position that the catalog the child opens is named at. An inherited catalog is the parent's, at the parent's
    /// position. A projected one is the child's own and stands where its log begins, below every root that the child cuts.
    pub fn catalog_at(&self) -> rtdb_value::coord::Lsn {
        let projected = self.filtered.is_some() || self.shared.is_some();
        rtdb_value::coord::Lsn(if projected { 0 } else { self.at })
    }

    /// The parent system time the child reads its inherited root as of, within the cap its basis names.
    pub fn as_of(&self) -> Option<Timestamp> {
        reads_as_of(self.read_time()).map(Timestamp)
    }

    fn read_time(&self) -> ReadTime {
        match (self.cut, self.cut.exact()) {
            (_, Some(cut)) => ReadTime::Exact { time: cut.time.0, cap: cut.cap.map(|cap| cap.0) },
            (ForkCut::DeclaredLoss { .. }, None) => ReadTime::Loss { shared: self.shared.as_ref().map(|image| image.time.0) },
            (ForkCut::Head | ForkCut::Exact { .. }, None) => ReadTime::Head,
        }
    }

    /// The genesis catalog binds a capped fork to its recorded parent time.
    /// The birth root retains the requested as-of time for reading the parent.
    pub fn genesis_cap_time(&self) -> Option<Timestamp> {
        genesis_cap(self.read_time()).map(Timestamp)
    }

    /// The valid-time upper bound for a bitemporal fork, if set.
    pub fn valid_time(&self) -> Option<Timestamp> {
        self.cut.exact().and_then(|cut| cut.valid_time)
    }

    pub fn catalog_owner(&self) -> Uuid {
        self.filtered.as_ref().map(|image| image.owner)
            .or_else(|| self.shared.as_ref().map(|image| image.owner)).unwrap_or(self.parent)
    }

    fn check_catalog(&self) -> Result<()> { fork_catalog::judge(self.catalog_facts()).map_err(unsound_catalog) }

    fn catalog_facts(&self) -> CatalogFacts {
        CatalogFacts {
            at: self.at,
            frontier: self.frontier.0,
            cut: match self.cut {
                ForkCut::Head => CutFacts::Head,
                ForkCut::Exact { position, time, .. } => CutFacts::Exact(Point { position, time: time.0 }),
                ForkCut::DeclaredLoss { lost, inherited } => CutFacts::Loss {
                    of_parent: lost == self.parent, inherited: inherited.map(|cut| cut.position),
                },
            },
            filtered: self.filtered.as_ref().map(|image| Point { position: image.position, time: image.time.0 }),
            shared: self.shared.as_ref().map(|image| SharedFacts { time: image.time.0, of_parent: image.owner == self.parent }),
        }
    }

    pub fn catalog_root(&self) -> rtdb_value::object::ObjectRef {
        rtdb_value::object::ObjectRef {
            name: crate::catalog::root_name(crate::catalog::database_id(self.catalog_owner()), self.catalog_at()),
            digest: self.filtered.as_ref().map(|image| image.digest)
                .or_else(|| self.shared.as_ref().map(|image| image.digest)).unwrap_or(self.root),
        }
    }

    pub fn checkpoint_image(&self, parent: &Checkpoint) -> Result<Option<ColdImage>> {
        let Some(image) = &self.filtered else { return Ok(None); };
        let root = ColdRoot::decode(&image.parent_root)?;
        if !names_root(parent, &image.parent_root)
            || !matches!(&root, ColdRoot::Root(root) if is_parent_root(
                (root.root_publish.through.0, root.root_publish.root), root.root_publish.frontier.0, (self.at, self.root), self.frontier.0))
        {
            return Err(malformed("a filtered fork's checkpoint names another parent root"));
        }
        ColdImage::of(&root, RootBasis::Checkpoint(Box::new(parent.clone()))).map(Some)
    }
}

/// A regional replacement's birth root, on `RootBasis::Empty` at position zero (IDEAL §0.2, Ruling 4: only `Empty`
/// names no checkpoint).
/// `root_publish` names the catalog the certified image was projected into at the certified cut: its `through` is
/// position zero, its `frontier` the cut's version and its `t_through` the cut's time, so the replacement's aligned
/// stream (`FrameCoordinates::aligned_at(0, frontier)`) keeps the source's versions and times.
/// `binding` is what the birth is bound to in place of a source keeper checkpoint: the source, its fork family, the
/// database certificate, the inventoried base object and the certified cut.
/// `owner` is the database whose id names the catalog: the replacement, or the never-flushed replacement whose declared
/// loss `lost` an in-Cell successor inherits it from.
/// `owed` holds every erase by unit of the family through the head the image was opened at. The projected files are
/// already masked under all of them, but no ledger of this storage domain records them, so the database born on
/// this root holds them from its birth and owes each a resolution of its own history before its first root of its own.
/// They are strictly ordered by issuer and position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportedRoot {
    pub owner: Uuid,
    /// The source's, with its audience renamed to this Cell. The first writer signs them in the birth.
    pub terms: BirthTerms,
    pub lost: Option<Uuid>,
    pub binding: ImageBinding,
    pub root_publish: RootPublish,
    pub owed: Vec<AppliedClosure>,
    pub custody_edep: Option<u64>,
    /// Monotone keeper-witnessed lower bound carried across the fork so expiry never reverses
    /// even when the fork adopts an older historical root or projects a filtered catalog.
    pub witnessed_floor: Option<Timestamp>,
}

impl ImportedRoot {
    /// The family may have advanced since the first attempt at this exact certificate.
    /// `realm` is the Cell the replacement is born in, which renames the source's audience.
    pub fn matches_birth(&self, owner: Uuid, binding: &ImageBinding, image: &CertifiedImage, realm: &CellName) -> bool {
        self.owner == owner && self.lost.is_none() && self.binding == *binding
            && image.birth().replacement_terms(realm).is_ok_and(|terms| self.terms == terms)
            && self.owed == image.birth_closures()
    }

    /// The top page of the imported catalog, named for its owner at position zero.
    pub fn catalog_root(&self) -> rtdb_value::object::ObjectRef {
        crate::catalog::roots::root(self.owner, &self.root_publish)
    }

    /// The version the database's history begins at: the certified cut's, in the source's version space.
    pub fn birth_version(&self) -> Version {
        self.root_publish.frontier
    }

    /// The database whose declared loss the database born on this root succeeds: the in-Cell predecessor, or the
    /// regional source.
    pub fn predecessor(&self) -> Uuid {
        self.lost.unwrap_or(self.binding.source)
    }

    fn check(&self) -> Result<()> {
        let (publish, cut) = (&self.root_publish, &self.binding.cut);
        let import = Import {
            owner: self.owner.as_u128(), source: self.binding.source.as_u128(), lost: self.lost.map(|lost| lost.as_u128()),
            cut_of: u128::from_be_bytes(cut.basis.database_id()),
            through: publish.through.0, frontier: publish.frontier.0, cut_version: cut.basis.version().0,
            time: publish.t_through.0, cut_time: cut.system_time.0,
        };
        if !import.is_at_its_cut() {
            return Err(malformed("an imported root disagrees with its certified cut"));
        }
        check_owed(&self.owed)
    }

    fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        let binding = &self.binding;
        let root_publish = crate::sections::RootPublish(self.root_publish.clone()).encode()?;
        let mut bytes = image(&stored::ImportedBirth {
            owner: self.owner.into_bytes(),
            terms: stored_terms(self.terms),
            lost: match self.lost {
                None => stored::Predecessor::None,
                Some(lost) => stored::Predecessor::Lost { database: lost.into_bytes() },
            },
            source: binding.source.into_bytes(),
            lineage: binding.lineage.into_bytes(),
            certificate_digest: binding.certificate_digest,
            base_digest: binding.base_digest,
            position: binding.position,
            version: binding.cut.basis.version().0,
            system_time: binding.cut.system_time.0,
        });
        put_owed(&mut bytes, &self.owed)?;
        bytes.extend_from_slice(&root_publish);
        Ok(bytes)
    }

    fn decode_body(bytes: &[u8]) -> Result<Self> {
        let (head, mut bytes) = stored::ImportedBirth::restore(bytes).map_err(|_| malformed("an imported root is truncated or its loss predecessor is malformed"))?;
        let owed = take_owed(&mut bytes)?;
        let root_publish = named_publication(bytes, "an imported root names no publication")?;
        let source = Uuid::from_bytes(head.source);
        let binding = ImageBinding {
            source, lineage: Uuid::from_bytes(head.lineage), certificate_digest: head.certificate_digest, base_digest: head.base_digest,
            position: head.position,
            cut: rtdb_value::coord::TimedCut {
                basis: rtdb_value::coord::Cut::new(head.source, head.version), system_time: Timestamp(head.system_time),
            },
        };
        let lost = match head.lost {
            stored::Predecessor::None => None,
            stored::Predecessor::Lost { database } => Some(Uuid::from_bytes(database)),
        };
        let root = Self {
            owner: Uuid::from_bytes(head.owner), terms: birth_terms(&head.terms)?, lost, binding, root_publish, owed,
            custody_edep: None, witnessed_floor: None,
        };
        root.check()?;
        Ok(root)
    }
}

/// What the reference bytes of a root decode to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColdRoot {
    /// A database created empty, keeping superseded versions for `window` from its first cut.
    /// A loss successor names the never-flushed predecessor and stays parked until its checked `End` names the successor.
    /// The first writer signs `lineage_policy` and `terms` in the database's birth. A loss successor is always of mutable lineage.
    Empty {
        window: Duration, terms: BirthTerms, lost: Option<Uuid>, lineage_policy: LineagePolicy, census: CensusRegister,
        custody_edep: Option<u64>,
    },
    Root(RootRef),
    Fork(ForkRoot),
    /// A regional replacement's birth root, or an in-Cell loss successor's of a replacement that never flushed.
    Imported(ImportedRoot),
}

/// A root this build opened, the evidence the state a seat installs is folded from (`Committed::from_cold` takes only
/// one). Its field is private to this module, and only the decoder of stored root bytes forms one: [`ColdRoot::open`]
/// and [`ColdImage::opened`] go through [`ColdRoot::decode`], which reaches a birth root's body only through
/// `encoder::base` and a published root's only through its `RootPublish`, both naming this build's fold encoder, and
/// [`ColdRoot::opened_birth`] reads this build's own encoding of a birth root back through the same decoder. So no state
/// that a base of another encoder names is ever opened, whatever variant of [`ColdRoot`] a caller builds by hand.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened<T> {
    root: T,
    last_masking: Lsn,
}

impl<T> Opened<T> {
    /// The root that was opened.
    pub fn root(&self) -> &T { &self.root }

    /// The last masking position at or below the cut that the root covers. A head can name a later one than its root does.
    pub fn last_masking(&self) -> Lsn { self.last_masking }
}

/// Decodes a root's reference bytes through [`ColdRoot::decode`] and returns its committed system time,
/// propagating decode errors instead of swallowing them.
pub fn cold_root_time(bytes: &[u8]) -> Result<Option<i64>> {
    let time = match ColdRoot::decode(bytes)? {
        ColdRoot::Root(root) => Some(root.root_publish.t_through),
        ColdRoot::Fork(root) => match (&root.filtered, root.cut.exact()) {
            (Some(image), _) => Some(image.time),
            (None, Some(cut)) => Some(cut.time),
            (None, None) => root.shared.as_ref().map(|image| image.time),
        },
        ColdRoot::Imported(root) => Some(root.root_publish.t_through),
        ColdRoot::Empty { .. } => None,
    };
    Ok(roots_step::cold_root_time_valid(time.map(|time| time.0), Timestamp::MIN.0))
}

/// A root object as the store holds it: the root bytes a head names, digested by its checkpoint, and the basis that
/// makes them checkable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootObject {
    pub root: Bytes,
    pub basis: RootBasis,
}

impl RootObject {
    pub fn encode(&self) -> Result<Bytes> {
        let basis = basis_codec::bytes(&self.basis)
            .ok_or_else(|| malformed("a root object stands on a birth or on a checkpoint of its database"))?;
        object_frame::join(&self.root, &basis).map(Bytes::from).ok_or_else(|| malformed("a root exceeds the object range"))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (root, basis) = object_frame::split(bytes).map_err(|unframed| match unframed {
            Unframed::Truncated => malformed("a root object is truncated"),
            Unframed::Format(format) => object_format(format),
        })?;
        let root = Bytes::copy_from_slice(root);
        let basis = basis_codec::read(basis).ok_or_else(|| malformed("a root object's basis does not decode"))?;
        let object = Self { root, basis };
        // The frame and basis codecs would otherwise read an object from bytes that are not its encoding. Accepting only
        // the writer's encoding gives every object one stored form (the decision catalog pages end with).
        if !crate::catalog::is_encoding(bytes, &object.encode()?) {
            return Err(malformed("a root object is not its canonical encoding"));
        }
        Ok(object)
    }

    /// The stored form of a birth root of `db`. The name of a birth object is fixed before its content is, so the content
    /// carries the digest that a publication's name carries. It covers the database id: an empty birth has no other
    /// field that says which database it belongs to.
    ///
    /// The digest detects damage and an object under another database's name. It is no proof of origin: whoever can write
    /// the bucket can also compute it, and that stays with assumption X-8.
    pub fn encode_birth(&self, db: Uuid) -> Result<Bytes> {
        let mut bytes = self.encode()?.to_vec();
        let digest = birth_digest(db, &bytes);
        bytes.extend_from_slice(&digest);
        Ok(bytes.into())
    }

    fn decode_birth(db: Uuid, bytes: &[u8]) -> Result<Self> {
        // An object of another format need not end with this digest, so its format is named before the digest is checked.
        if let Err(Unframed::Format(format)) = object_frame::split(bytes) {
            return Err(object_format(format));
        }
        let Some((framed, digest)) = bytes.split_last_chunk::<32>() else {
            return Err(malformed("a birth root object is truncated"));
        };
        if birth_digest(db, framed) != *digest {
            return Err(malformed("a birth root object disagrees with its digest or belongs to another database"));
        }
        Self::decode(framed)
    }

    /// The root this object holds, decoded, with its basis.
    pub fn image(&self) -> Result<ColdImage> {
        self.checked_root().map(|(image, _)| image)
    }

    fn checked_root(&self) -> Result<(ColdImage, ColdRoot)> {
        let root = ColdRoot::decode(&self.root)?;
        Ok((ColdImage::of(&root, self.basis.clone())?, root))
    }

    /// Check the outer object (including the basis) before exposing its inner reference.
    pub fn stored(db: Uuid, key: &ObjectKey, bytes: &[u8]) -> Result<ColdImage> {
        let birth = names_birth(db, key);
        let object = if birth { Self::decode_birth(db, bytes)? } else { Self::decode(bytes)? };
        let (image, root) = object.checked_root()?;
        let held = held_root(db, key, bytes, &image, &root);
        match misfiled(held, birth, Some(root.object_position()) == root_key_position(db, key)) {
            None => Ok(image),
            Some(why) => Err(misfiled_error(why)),
        }
    }
}

fn held_root(db: Uuid, key: &ObjectKey, bytes: &[u8], image: &ColdImage, root: &ColdRoot) -> Held {
    match root {
        ColdRoot::Root(own) => Held::Own {
            named: matches!(read_name(db, key), Some(RootName::Own { catalog, digest, .. })
                if catalog == own.root_publish.root && digest == root_digest(bytes)),
            owned: image.is_owned_by(db),
        },
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_) => Held::Birth,
    }
}

fn misfiled_error(why: Misfiled) -> Anomaly {
    malformed(match why {
        Misfiled::Position => "a root object is named for another database or position",
        Misfiled::Name => "a root object's name disagrees with its contents",
        Misfiled::Owner => OWNED_ELSEWHERE,
        Misfiled::Birth => "a birth image is stored under a publication key",
    })
}

const OWNED_ELSEWHERE: &str = "an owned image requires a checkpoint for this database";

fn object_format(format: u8) -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_FORMAT, format!("Root object format {format} is not known to this node"))
}

fn birth_digest(db: Uuid, framed: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    Sha256::new_with_prefix(b"rtdb/birth-root/1").chain_update(db.as_bytes()).chain_update(framed).finalize().into()
}

/// The cut that `checkpoint` proves, as a head would state it.
pub fn checkpoint_cut(checkpoint: &Checkpoint) -> SealedCut {
    SealedCut { through: checkpoint.through, chain: checkpoint.chain, opaque_root_digest: checkpoint.opaque_root_digest }
}

/// Whether `checkpoint` is over exactly the reference bytes `root`.
pub fn names_root(checkpoint: &Checkpoint, root: &[u8]) -> bool {
    digest_eq(&checkpoint.opaque_root_digest, &root_digest(root))
}

/// The root at a cut of a database: its reference bytes, the basis they are exact over, and the position and last masking
/// position there. A head names it by [`Self::cut`] and never holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdImage {
    pub root: Bytes,
    pub basis: RootBasis,
    pub through: Lsn,
    /// The root's own last masking position, or the later one that the head standing on it states ([`Self::masked_through`]).
    pub last_masking: Lsn,
}

impl ColdImage {
    /// The root that a database is created with, keeping superseded versions for `window` from its first
    /// cut. Refuses `rtdb.multi/history-window` for a zero window or one past [`MAX_HISTORY_WINDOW`] before anything
    /// is written.
    pub fn empty(window: Duration, terms: BirthTerms) -> Result<Self> {
        Self::empty_birth(window, CensusRegister::ungrouped(), LineagePolicy::Mutable, terms)
    }

    /// The birth root of a Create, whose repeat writes the same bytes again. A release that changes this must first finish or end every open Create.
    pub fn empty_birth(window: Duration, census: CensusRegister, lineage_policy: LineagePolicy, terms: BirthTerms) -> Result<Self> {
        Self::of(&ColdRoot::Empty { window: birth_window(window)?, terms, lost: None, lineage_policy, census, custody_edep: None }, RootBasis::Empty)
    }

    /// Includes the admitted client stamp in the authenticated birth image before it is registered.
    pub fn with_birth_custody_edep(self, cover: Option<u64>) -> Result<Self> {
        let Some(cover) = cover else { return Ok(self) };
        let mut root = self.decode()?;
        root.set_birth_custody_edep(cover)?;
        Self::of(&root, self.basis)
    }

    /// `root` on `basis`: a database's own root is exact at its `through`, a birth root where the log of the child begins.
    pub fn of(root: &ColdRoot, basis: RootBasis) -> Result<Self> {
        let through = Self::position(root, &basis)?;
        let image = Self { root: root.encode()?, basis, through, last_masking: root.last_masking() };
        image.check_reference(root)?;
        Ok(image)
    }

    fn position(root: &ColdRoot, basis: &RootBasis) -> Result<Lsn> {
        match roots_step::cut_basis_kind(root.kind_tag(), basis_kind_tag(basis)) {
            roots_step::CutBasisDecision::OwnedCheckpoint => {}
            roots_step::CutBasisDecision::OwnedNeedsCheckpoint => return Err(malformed("an owned root requires its checkpoint")),
            roots_step::CutBasisDecision::EmptyBirth => {}
            roots_step::CutBasisDecision::ForkBirth => {
                let (ColdRoot::Fork(fork), RootBasis::Fork { parent }) = (root, basis) else {
                    return Err(malformed("a birth root is not on its birth basis"));
                };
                check_fork_basis(fork, parent)?;
            }
            roots_step::CutBasisDecision::BirthBasisMismatch => return Err(malformed("a birth root is not on its birth basis")),
        }
        Ok(basis.cut().0)
    }

    fn require_owner(&self, db: Uuid) -> Result<()> {
        if self.is_owned_by(db) { Ok(()) } else { Err(malformed(OWNED_ELSEWHERE)) }
    }

    fn is_owned_by(&self, db: Uuid) -> bool { owned_by(db.as_u128(), self.basis.own_checkpoint().map(|cp| cp.log_ref.log.0)) }

    fn check_reference(&self, root: &ColdRoot) -> Result<()> {
        if !crate::catalog::readback::admits_masking(root.last_masking().0, self.last_masking.0, self.through.0) {
            return Err(malformed("the head disagrees with its root's masking position"));
        }
        if let ColdRoot::Root(own) = root {
            let Some(cp) = self.basis.own_checkpoint() else {
                return Err(malformed("an owned root requires its checkpoint"));
            };
            if !crate::catalog::readback::reference_agrees(
                names_root(cp, &self.root), own.through.0, self.through.0, cp.through.0,
            ) {
                return Err(malformed("the checkpoint disagrees with its root bytes or cut"));
            }
        }
        Ok(())
    }

    /// This image under a head whose last masking record is at `frontier`. The head's can pass the root's, since a record
    /// above the root's own mark can mask, and never falls below it.
    pub fn masked_through(self, frontier: Lsn) -> Result<Self> {
        let image = Self { last_masking: frontier, ..self };
        image.decode()?;
        Ok(image)
    }

    /// How a head states this root.
    pub fn cut(&self) -> SealedCut {
        SealedCut { through: self.through, chain: self.chain(), opaque_root_digest: root_digest(&self.root) }
    }

    /// The root that the bytes hold, checked against the basis and the cut.
    pub fn decode(&self) -> Result<ColdRoot> {
        let root = ColdRoot::decode(&self.root)?;
        if Self::position(&root, &self.basis)? != self.through {
            return Err(malformed("the head disagrees with its basis"));
        }
        self.check_reference(&root)?;
        Ok(root)
    }

    /// [`Self::decode`], kept as the evidence that this build opened the root (see [`Opened`]).
    pub fn opened(&self) -> Result<Opened<ColdRoot>> {
        Ok(Opened { root: self.decode()?, last_masking: self.last_masking })
    }

    /// Extract the identity from a sealed head or the exact checkpoint a wake continued.
    /// The caller establishes the head or genesis authority separately.
    pub fn parked_publication(&self, db: Uuid) -> Result<rtdb_reclaim_ledger::collection::RegisteredRoot> {
        self.require_owner(db)?;
        let is_cp = matches!(&self.basis, RootBasis::Checkpoint(_));
        let decoded = self.decode()?;
        let ColdRoot::Root(root) = decoded else {
            return Err(parked_check_err(roots_step::parked_publication_valid(is_cp, false, 0, self.through.0)));
        };
        if root.root_publish.through.0 != self.through.0 {
            return Err(parked_check_err(roots_step::parked_publication_valid(is_cp, true, root.root_publish.through.0, self.through.0)));
        }
        match roots_step::parked_publication_valid(is_cp, true, root.root_publish.through.0, self.through.0) {
            roots_step::ParkedCheck::Valid => Ok((self.through.0, root.root_publish.root)),
            other => Err(parked_check_err(other)),
        }
    }

    /// The history's chain digest at `through`.
    pub fn chain(&self) -> Digest32 {
        self.basis.cut().1
    }

    /// This image as a root object.
    pub fn object(&self) -> RootObject {
        RootObject { root: self.root.clone(), basis: self.basis.clone() }
    }

    /// The object of this image, a publication by `publisher` or a birth without one, with its bytes, once a read of it gives this root back. A recovery
    /// refuses an object that reads as anything else, so none is written.
    fn named_object(&self, db: Uuid, publisher: Option<u64>) -> Result<(Passthrough, Bytes)> {
        let bytes = self.stored_bytes(db)?;
        let object = match publisher {
            Some(publisher) => root_object(db, self.through, publisher, self.catalog()?, &bytes)?,
            None => birth_object_path(db)?,
        };
        if RootObject::stored(db, object.key(), &bytes)?.object() != self.object() {
            return Err(malformed("a root object does not read back as its image"));
        }
        Ok((object, bytes))
    }

    /// The bytes of the object that holds this image for `db`.
    pub fn stored_bytes(&self, db: Uuid) -> Result<Bytes> {
        match self.decode()? {
            ColdRoot::Root(_) => self.object().encode(),
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_) => self.object().encode_birth(db),
        }
    }

    /// The digest of the catalog this image publishes, which the last part of its object's name starts with.
    pub fn catalog(&self) -> Result<[u8; 32]> {
        match self.decode()? {
            ColdRoot::Root(root) => Ok(root.root_publish.root),
            _ => Err(malformed("a birth root publishes no catalog of its own")),
        }
    }

    /// How many forks deep the database this root belongs to is.
    pub fn depth(&self) -> Result<u32> {
        Ok(self.decode()?.depth())
    }

    /// The history window a database born on this root keeps from its first cut; `None` for a root of the database's
    /// own, whose window is in its fold.
    pub fn birth_window(&self) -> Result<Option<Duration>> {
        Ok(self.decode()?.birth_window())
    }
}

impl ColdRoot {
    /// The last masking position at or below the root's cut, in the log of its database. A birth stands before every record.
    fn last_masking(&self) -> Lsn {
        match self {
            Self::Root(root) => root.last_masking,
            Self::Empty { .. } | Self::Fork(_) | Self::Imported(_) => Lsn(0),
        }
    }

    /// How far the versions of a database on this root lie above its log positions.
    pub fn version_line(&self) -> Result<rtdb_history::frame_header::FrameCoordinates> {
        use rtdb_history::frame_header::FrameCoordinates;
        match self {
            Self::Root(root) => FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier),
            // A regional replacement's stream is aligned at its certified cut from its birth.
            Self::Imported(imported) => FrameCoordinates::aligned_at(Lsn(0), imported.birth_version()),
            Self::Fork(fork) => fork.line(),
            Self::Empty { .. } => Ok(FrameCoordinates::default()),
        }
    }

    fn kind_tag(&self) -> roots_step::RootKindTag {
        match self {
            Self::Root(_) => roots_step::RootKindTag::Own,
            Self::Empty { .. } => roots_step::RootKindTag::Empty,
            Self::Imported(_) => roots_step::RootKindTag::Imported,
            Self::Fork(_) => roots_step::RootKindTag::Fork,
        }
    }

    /// The position the root's object is named for: zero for a birth root, which its creator writes before it knows
    /// anything else of the database.
    fn object_position(&self) -> Lsn {
        match self {
            Self::Root(root) => Lsn(roots_step::object_position_for(true, root.through.0)),
            Self::Empty { .. } | Self::Fork(_) | Self::Imported(_) => Lsn(roots_step::object_position_for(false, 0)),
        }
    }

    /// An imported root's catalog is projected into its owner's own files, so it is no fork deep.
    pub fn depth(&self) -> u32 {
        match self {
            Self::Root(root) => roots_step::root_depth_for(true, root.depth),
            Self::Fork(fork) => roots_step::root_depth_for(fork.filtered.is_none(), fork.depth),
            Self::Empty { .. } | Self::Imported(_) => roots_step::root_depth_for(false, 0),
        }
    }

    /// The database whose declared loss this root's database succeeds in this Cell: it serves only once that
    /// database's checked `End` names it as its lost successor.
    /// A regional replacement names none: its source's loss was declared in another Cell, and the replacement serves
    /// once this Cell's Control records its signed receipt.
    pub fn lost(&self) -> Option<Uuid> {
        match self {
            Self::Empty { lost, .. } => *lost,
            Self::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost, .. }, .. }) => Some(*lost),
            Self::Imported(imported) => imported.lost,
            Self::Fork(_) | Self::Root(_) => None,
        }
    }

    /// The window a database born on this root keeps from its first cut; `None` for a root whose catalog carries its
    /// fold, as an imported root's carries the source's window.
    pub fn birth_window(&self) -> Option<Duration> {
        match self {
            Self::Empty { window, .. } => Some(*window),
            Self::Fork(fork) => Some(fork.window),
            Self::Root(_) | Self::Imported(_) => None,
        }
    }

    /// What the first writer born on this root signs in the birth; `None` for a published root, whose database's signed
    /// birth already holds it.
    pub fn terms(&self) -> Option<BirthTerms> {
        match self {
            Self::Empty { terms, .. } => Some(*terms),
            Self::Fork(fork) => Some(fork.terms),
            Self::Imported(imported) => Some(imported.terms),
            Self::Root(_) => None,
        }
    }

    pub fn imported(&self) -> Option<&ImportedRoot> {
        match self {
            Self::Imported(imported) => Some(imported),
            Self::Empty { .. } | Self::Root(_) | Self::Fork(_) => None,
        }
    }

    /// The family erases a database opened on this root owes a resolution of its own history, which no erase ledger
    /// of this storage domain records.
    pub fn owed(&self) -> &[AppliedClosure] {
        match self {
            Self::Root(root) => &root.owed,
            Self::Fork(fork) => &fork.owed,
            Self::Imported(imported) => &imported.owed,
            Self::Empty { .. } => &[],
        }
    }

    fn set_birth_custody_edep(&mut self, cover: u64) -> Result<()> {
        if !roots_step::birth_custody_allowed(self.kind_tag()) {
            return Err(malformed("Only a birth root carries a custody dependency"));
        }
        match self {
            Self::Empty { custody_edep, .. } => *custody_edep = Some(cover),
            Self::Fork(fork) => fork.custody_edep = Some(cover),
            Self::Imported(imported) => imported.custody_edep = Some(cover),
            Self::Root(_) => return Err(malformed("Only a birth root carries a custody dependency")),
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Bytes> {
        let mut bytes = self.encode_bare()?;
        // An imported root carries its own list in its body.
        if let Self::Root(RootRef { owed, .. }) | Self::Fork(ForkRoot { owed, .. }) = self && !owed.is_empty() {
            check_owed(owed)?;
            let mut owing = vec![FORMAT, OWING];
            put_owed(&mut owing, owed)?;
            owing.put_slice(&bytes);
            bytes = owing.into();
        }
        let (custody_edep, floor) = match self {
            Self::Empty { custody_edep, .. } => (*custody_edep, None),
            Self::Fork(fork) => (fork.custody_edep, fork.witnessed_floor),
            Self::Imported(imported) => (imported.custody_edep, imported.witnessed_floor),
            Self::Root(_) => (None, None),
        };
        let witnessed_floor = floor.map(|floor| floor.0.cast_unsigned());
        Ok(root_layout::join(&Marks { custody_edep, witnessed_floor }, &bytes).into())
    }

    fn encode_bare(&self) -> Result<Bytes> {
        let mut bytes = BytesMut::new();
        bytes.put_u8(FORMAT);
        match self {
            Self::Empty { window, terms, lost, lineage_policy, census, .. } => {
                encode_empty_bare(&mut bytes, *window, *terms, *lost, *lineage_policy, census)?;
            }
            Self::Root(root) => {
                bytes.put_u8(ROOT);
                bytes.put_slice(&root.encode()?);
            }
            Self::Imported(imported) => {
                bytes.put_u8(IMPORTED);
                bytes.put_slice(&imported.encode()?);
            }
            Self::Fork(fork) => encode_fork_bare(&mut bytes, fork)?,
        }
        Ok(bytes.freeze())
    }

    /// Stored root bytes as a root this build opens: [`Self::decode`], kept as evidence.
    pub fn open(bytes: &[u8]) -> Result<Opened<Self>> {
        let root = Self::decode(bytes)?;
        Ok(Opened { last_masking: root.last_masking(), root })
    }

    /// A birth root this build made, opened as a stored one would be: its own encoding, which names this build's fold
    /// encoder, read back by [`Self::open`]. A published root opens only from the bytes its writer stored.
    pub fn opened_birth(&self) -> Result<Opened<Self>> {
        if let Self::Root(_) = self {
            return Err(malformed("A published root opens only from its stored bytes"));
        }
        Self::open(&self.encode()?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let root = Self::decode_marked(bytes)?;
        // CBOR and protobuf read one value from several spellings. A root is only the one its writer gives.
        if !crate::catalog::is_encoding(bytes, &root.encode()?) {
            return Err(malformed("a root is not its canonical encoding"));
        }
        Ok(root)
    }

    fn decode_marked(bytes: &[u8]) -> Result<Self> {
        let (marks, bare) = root_layout::split(bytes).ok_or_else(|| malformed("a root's marks are truncated, repeated or out of order"))?;
        let (format_ok, tag) = bare.first().zip(bare.get(1)).map_or((false, u8::MAX), |(&f, &t)| (f == FORMAT, t));
        match roots_step::mark_kind_valid(marks.custody_edep.is_some(), marks.witnessed_floor.is_some(), format_ok, tag) {
            roots_step::MarkValidation::InvalidCustody => return Err(malformed("A custody mark requires one birth root")),
            roots_step::MarkValidation::InvalidWitnessedFloor => return Err(malformed("A witnessed-floor mark requires a fork or imported birth root")),
            roots_step::MarkValidation::Valid => {}
        }
        let mut root = Self::decode_bare(bare)?;
        if let Some(dependency) = marks.custody_edep { root.set_birth_custody_edep(dependency)?; }
        apply_witnessed_floor(&mut root, marks.witnessed_floor)?;
        Ok(root)
    }

    fn decode_bare(mut bytes: &[u8]) -> Result<Self> {
        require_format(&mut bytes)?;
        let tag = take_u8(&mut bytes)?;
        let bytes = strip_fold_encoder(tag, bytes)?;
        match roots_step::bare_tag_kind(tag) {
            roots_step::BareRootTag::Fork => {
                let (head, bytes) = stored::ForkBirth::restore(bytes)
                    .map_err(|_| malformed("a fork root is truncated, or its cut or catalog image is malformed"))?;
                let cut = fork_cut(head.cut);
                let (filtered, shared) = match head.image {
                    stored::BirthImage::Parent if bytes.is_empty() => (None, None),
                    stored::BirthImage::Shared { owner, digest, time } if bytes.is_empty() =>
                        (None, Some(CappedFork { owner: Uuid::from_bytes(owner), digest, time: Timestamp(time) })),
                    stored::BirthImage::Filtered { owner, digest, position, time, filter_digest, filter_len } => {
                        let size = filter_len as usize;
                        (Some(build_filtered_fork(owner, digest, position, time, filter_digest, size, cut, bytes)?), None)
                    }
                    _ => return Err(malformed("bytes follow a fork root's catalog image")),
                };
                let fork = ForkRoot {
                    parent: Uuid::from_bytes(head.parent), at: head.at, frontier: Version(head.frontier), root: head.root, cut,
                    depth: head.depth, window: decoded_window(head.window)?, birth_time: Timestamp(head.birth_time),
                    terms: birth_terms(&head.terms)?, filtered, shared, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
                };
                fork.check_catalog()?;
                Ok(Self::Fork(fork))
            }
            other => decode_non_fork_bare(other, bytes),
        }
    }
}

fn strip_fold_encoder(tag: u8, bytes: &[u8]) -> Result<&[u8]> {
    if !roots_step::needs_fold_encoder(tag) { return Ok(bytes); }
    let mut input = Reader::new(bytes);
    let named = input.u64_be().map_err(|_| malformed("a birth root names no fold encoder"))?;
    crate::sections::opened_base(named, input.left())
}

fn decode_non_fork_bare(tag: roots_step::BareRootTag, bytes: &[u8]) -> Result<ColdRoot> {
    match tag {
        roots_step::BareRootTag::RetiredCovered => Err(malformed("The covered birth root tag is retired")),
        roots_step::BareRootTag::Owing => decode_owing_bare(bytes),
        roots_step::BareRootTag::Empty => decode_empty_bare(bytes),
        roots_step::BareRootTag::Root => RootRef::decode_body(bytes).map(ColdRoot::Root),
        roots_step::BareRootTag::Imported => ImportedRoot::decode_body(bytes).map(ColdRoot::Imported),
        roots_step::BareRootTag::Fork | roots_step::BareRootTag::Unknown => Err(malformed("unknown root kind")),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_filtered_fork(
    owner: [u8; 16], digest: [u8; 32], position: u64, time: i64, filter_digest: [u8; 32],
    size: usize, cut: ForkCut, bytes: &[u8],
) -> Result<FilteredFork> {
    if !roots_step::filtered_slice_bounds(size, bytes.len(), matches!(cut, ForkCut::DeclaredLoss { .. })) {
        return Err(malformed("a filtered fork's filter or parent root is truncated"));
    }
    let (sealed_filter, parent_root) = bytes.split_at(size);
    Ok(FilteredFork {
        owner: Uuid::from_bytes(owner), digest, position, time: Timestamp(time), filter_digest,
        sealed_filter: Bytes::copy_from_slice(sealed_filter), parent_root: Bytes::copy_from_slice(parent_root),
    })
}

fn basis_kind_tag(basis: &RootBasis) -> roots_step::BasisKindTag {
    match basis {
        RootBasis::Checkpoint(_) => roots_step::BasisKindTag::Checkpoint,
        RootBasis::Empty => roots_step::BasisKindTag::Empty,
        RootBasis::Fork { .. } => roots_step::BasisKindTag::Fork,
        // A loss is what ended a head. The root that survives it stands on the basis of its own object.
        RootBasis::Lost { .. } => roots_step::BasisKindTag::Other,
    }
}

fn parked_check_err(check: roots_step::ParkedCheck) -> Anomaly {
    malformed(match check {
        roots_step::ParkedCheck::NeedsCheckpoint => "a parked publication needs an owned checkpoint",
        roots_step::ParkedCheck::NotPublication => "a parked checkpoint names no publication",
        roots_step::ParkedCheck::PositionMismatch | roots_step::ParkedCheck::Valid => "a parked publication names another physical position",
    })
}

fn check_fork_basis(fork: &ForkRoot, parent: &Checkpoint) -> Result<()> {
    if !forks_at(fork.parent.as_u128(), fork.at, parent.log_ref.log.0, parent.through.0) {
        return Err(malformed("a fork names another parent or another position of it"));
    }
    if let Some(embedded) = fork.checkpoint_image(parent)?
        && embedded.decode()?.owed() != fork.owed.as_slice()
    {
        return Err(malformed("a filtered birth changed its parent checkpoint obligations"));
    }
    Ok(())
}

fn apply_witnessed_floor(root: &mut ColdRoot, witnessed_floor: Option<u64>) -> Result<()> {
    let Some(floor) = witnessed_floor.map(|time| Timestamp(time.cast_signed())) else { return Ok(()); };
    match root {
        ColdRoot::Fork(fork) => fork.witnessed_floor = Some(floor),
        ColdRoot::Imported(imported) => imported.witnessed_floor = Some(floor),
        ColdRoot::Empty { .. } | ColdRoot::Root(_) => return Err(malformed("Only a fork or imported birth root carries a witnessed floor")),
    }
    Ok(())
}

fn encode_empty_bare(
    bytes: &mut BytesMut, window: Duration, terms: BirthTerms, lost: Option<Uuid>, lineage_policy: LineagePolicy, census: &CensusRegister,
) -> Result<()> {
    bytes.put_u8(EMPTY);
    bytes.put_u64(crate::sections::FOLD_ENCODER);
    let stored_policy = match roots_step::empty_birth_lineage(lost.is_some(), matches!(lineage_policy, LineagePolicy::Immutable)) {
        roots_step::EmptyBirthKind::Mutable => stored::EmptyLineage::Mutable,
        roots_step::EmptyBirthKind::Successor => stored::EmptyLineage::Successor {
            lost: lost.ok_or_else(|| malformed("missing loss predecessor"))?.into_bytes(),
        },
        roots_step::EmptyBirthKind::Immutable => stored::EmptyLineage::Immutable,
        roots_step::EmptyBirthKind::InvalidImmutableSuccessor => return Err(malformed("an immutable lineage has no loss successor")),
    };
    bytes.put_slice(&image(&stored::EmptyBirth { window: window_micros(window)?, terms: stored_terms(terms), lineage_policy: stored_policy }));
    let mut declaration = Vec::new();
    ciborium::into_writer(census, &mut declaration)
        .map_err(|_| malformed("an empty birth root's census register could not be encoded"))?;
    bytes.put_slice(&declaration);
    Ok(())
}

fn encode_fork_bare(bytes: &mut BytesMut, fork: &ForkRoot) -> Result<()> {
    fork.check_catalog()?;
    bytes.put_u8(FORK);
    bytes.put_u64(crate::sections::FOLD_ENCODER);
    let catalog = match (&fork.filtered, &fork.shared) {
        (None, None) => stored::BirthImage::Parent,
        (None, Some(shared)) => stored::BirthImage::Shared {
            owner: shared.owner.into_bytes(), digest: shared.digest, time: shared.time.0,
        },
        (Some(filtered), _) => stored::BirthImage::Filtered {
            owner: filtered.owner.into_bytes(), digest: filtered.digest, position: filtered.position, time: filtered.time.0,
            filter_digest: filtered.filter_digest,
            filter_len: u32::try_from(filtered.sealed_filter.len()).map_err(|_| malformed("a sealed fork filter is too large"))?,
        },
    };
    bytes.put_slice(&image(&stored::ForkBirth {
        parent: fork.parent.into_bytes(), at: fork.at, frontier: fork.frontier.0, root: fork.root, depth: fork.depth,
        window: window_micros(fork.window)?, birth_time: fork.birth_time.0, terms: stored_terms(fork.terms),
        cut: stored_cut(fork.cut), image: catalog,
    }));
    if let Some(filtered) = &fork.filtered {
        bytes.put_slice(&filtered.sealed_filter);
        bytes.put_slice(&filtered.parent_root);
    }
    Ok(())
}

fn decode_owing_bare(mut bytes: &[u8]) -> Result<ColdRoot> {
    let owing = take_owed(&mut bytes)?;
    let (format_ok, next_tag) = bytes.first().zip(bytes.get(1)).map_or((false, u8::MAX), |(&f, &t)| (f == FORMAT, t));
    if !roots_step::owing_body_admitted(owing.is_empty(), format_ok, next_tag) {
        return Err(malformed("An owing root requires its family erases and one bare root"));
    }
    let mut root = ColdRoot::decode_bare(bytes)?;
    if let ColdRoot::Root(RootRef { owed, .. }) | ColdRoot::Fork(ForkRoot { owed, .. }) = &mut root {
        *owed = owing;
    }
    Ok(root)
}

fn decode_empty_bare(bytes: &[u8]) -> Result<ColdRoot> {
    let (head, bytes) = stored::EmptyBirth::restore(bytes)
        .map_err(|_| malformed("an empty birth root is truncated, or its lineage policy or loss predecessor is malformed"))?;
    let window = decoded_window(head.window)?;
    let terms = birth_terms(&head.terms)?;
    let (lost, lineage_policy) = match head.lineage_policy {
        stored::EmptyLineage::Mutable => (None, LineagePolicy::Mutable),
        stored::EmptyLineage::Successor { lost } => (Some(Uuid::from_bytes(lost)), LineagePolicy::Mutable),
        stored::EmptyLineage::Immutable => (None, LineagePolicy::Immutable),
    };
    let census = rtdb_value::cbor_record::decode(bytes)
        .map_err(|_| malformed("an empty birth root's census register is malformed"))?;
    Ok(ColdRoot::Empty { window, terms, lost, lineage_policy, census, custody_edep: None })
}

fn stored_terms(terms: BirthTerms) -> stored::Terms {
    stored::Terms { statement: terms.statement.bytes(), audience: terms.audience.bytes() }
}

fn birth_terms(terms: &stored::Terms) -> Result<BirthTerms> {
    Ok(BirthTerms {
        statement: BirthStatement::new(terms.statement).ok_or_else(|| malformed("a birth root carries no statement"))?,
        audience: AudienceDigest::new(terms.audience),
    })
}

fn stored_cap(cap: Option<Timestamp>) -> stored::Cap {
    match cap {
        None => stored::Cap::None,
        Some(time) => stored::Cap::At { time: time.0 },
    }
}

fn read_cap(cap: stored::Cap) -> Option<Timestamp> {
    match cap {
        stored::Cap::None => None,
        stored::Cap::At { time } => Some(Timestamp(time)),
    }
}

fn stored_cut(cut: ForkCut) -> stored::BirthCut {
    match cut {
        ForkCut::Head => stored::BirthCut::Head,
        ForkCut::Exact { position, time, cap, valid_time: None } => {
            stored::BirthCut::Exact { position, time: time.0, cap: stored_cap(cap) }
        }
        ForkCut::Exact { position, time, cap, valid_time: Some(valid) } => {
            stored::BirthCut::Bitemporal { position, time: time.0, cap: stored_cap(cap), valid_time: valid.0 }
        }
        ForkCut::DeclaredLoss { lost, inherited: None } => stored::BirthCut::Loss { lost: lost.into_bytes() },
        ForkCut::DeclaredLoss { lost, inherited: Some(cut) } => {
            let (position, time, cap) = (cut.position, cut.time.0, stored_cap(cut.cap));
            stored::BirthCut::InheritedLoss {
                lost: lost.into_bytes(),
                cut: match cut.valid_time {
                    None => stored::InheritedCut::Exact { position, time, cap },
                    Some(valid) => stored::InheritedCut::Bitemporal { position, time, cap, valid_time: valid.0 },
                },
            }
        }
    }
}

fn fork_cut(cut: stored::BirthCut) -> ForkCut {
    match cut {
        stored::BirthCut::Head => ForkCut::Head,
        stored::BirthCut::Loss { lost } => ForkCut::DeclaredLoss { lost: Uuid::from_bytes(lost), inherited: None },
        stored::BirthCut::Exact { position, time, cap } => {
            ForkCut::Exact { position, time: Timestamp(time), cap: read_cap(cap), valid_time: None }
        }
        stored::BirthCut::Bitemporal { position, time, cap, valid_time } => {
            ForkCut::Exact { position, time: Timestamp(time), cap: read_cap(cap), valid_time: Some(Timestamp(valid_time)) }
        }
        stored::BirthCut::InheritedLoss { lost, cut } => {
            let (position, time, cap, valid_time) = match cut {
                stored::InheritedCut::Exact { position, time, cap } => (position, time, cap, None),
                stored::InheritedCut::Bitemporal { position, time, cap, valid_time } => (position, time, cap, Some(Timestamp(valid_time))),
            };
            ForkCut::DeclaredLoss {
                lost: Uuid::from_bytes(lost),
                inherited: Some(InheritedCut { position, time: Timestamp(time), cap: read_cap(cap), valid_time }),
            }
        }
    }
}

/// Appends `owed`, the family erases a root's database still owes a resolution: a count, then each erase with its length.
fn put_owed(bytes: &mut Vec<u8>, owed: &[AppliedClosure]) -> Result<()> {
    let count = u32::try_from(owed.len()).map_err(|_| malformed("a root owes too many family erases"))?;
    bytes.put_u32(count);
    for erase in owed {
        let effect = erase.erase.encode()?;
        let length = u32::try_from(effect.len()).map_err(|_| malformed("an owed family erase is too large"))?;
        bytes.put_slice(&image(&stored::OwedErase { issuer: erase.issuer.into_bytes(), position: erase.position, length }));
        bytes.put_slice(&effect);
    }
    Ok(())
}

fn take_owed(bytes: &mut &[u8]) -> Result<Vec<AppliedClosure>> {
    let mut input = Reader::new(*bytes);
    let count = input.u32_be().map_err(|_| malformed("a root's owed family erases are truncated"))?;
    *bytes = input.left();
    let mut owed = Vec::new();
    for _ in 0..count {
        let (head, rest) = stored::OwedErase::restore(bytes).map_err(|_| malformed("a root's owed family erase is truncated"))?;
        let length = usize::try_from(head.length).map_err(|_| malformed("an owed family erase is too large"))?;
        let mut input = Reader::new(rest);
        let erase = input.take(length).map_err(|_| malformed("a root's owed family erase is truncated"))?;
        *bytes = input.left();
        let erase = FamilyEraseEffect::decode(erase)
            .map_err(|_| malformed("a root's owed family erase is not canonical"))?;
        owed.push(AppliedClosure { issuer: Uuid::from_bytes(head.issuer), position: head.position, erase });
    }
    check_owed(&owed)?;
    Ok(owed)
}

/// Owed family erases are strictly ordered by issuer and position, so one debt has one encoding.
fn check_owed(owed: &[AppliedClosure]) -> Result<()> {
    let debts: Vec<_> = owed.iter().map(|erase| (erase.issuer.as_u128(), erase.position)).collect();
    if !ordered(&debts) {
        return Err(malformed("a root's owed family erases are not strictly ordered"));
    }
    Ok(())
}

impl RootRef {
    fn encode(&self) -> Result<Vec<u8>> {
        let root_publish = crate::sections::RootPublish(self.root_publish.clone()).encode()?;
        let mut bytes = image(&stored::Position { through: self.through.0, last_masking: self.last_masking.0, depth: self.depth });
        self.history.resume(self.root_publish.through.0)?;
        ciborium::into_writer(&self.history, &mut bytes)
            .map_err(|_| malformed("The root history checkpoint could not be encoded"))?;
        bytes.extend_from_slice(&root_publish);
        Ok(bytes)
    }

    fn decode_body(bytes: &[u8]) -> Result<Self> {
        let (at, mut bytes) = stored::Position::restore(bytes).map_err(|_| malformed("a root is truncated"))?;
        let (through, last_masking, depth) = (Lsn(at.through), Lsn(at.last_masking), at.depth);
        let history: rtdb_reclaim_ledger::root_history::RootCheckpoint = ciborium::from_reader(&mut bytes)
            .map_err(|_| malformed("The root history checkpoint is malformed"))?;
        let root_publish = named_publication(bytes, "a root names no publication")?;
        if !roots_step::root_position_valid(last_masking.0, through.0) {
            return Err(malformed("a root's last masking position is past its through"));
        }
        history.resume(root_publish.through.0)?;
        Ok(Self { history, root_publish, through, last_masking, depth, owed: Vec::new() })
    }
}

/// The prefix every root object of `db` is named under.
pub fn roots_prefix_key(db: Uuid) -> Result<ObjectKey> {
    Ok(rtdb_unit_store::passthrough::Passthrough::roots(db)?)
}

/// Birth is a single assignment before any writer exists, including for retries of a database creation.
pub fn birth_object_path(db: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::birth_root(db)?)
}

pub fn root_key(db: Uuid, through: Lsn, publisher: u64, catalog: [u8; 32], bytes: &[u8]) -> Result<ObjectKey> {
    Ok(root_object(db, through, publisher, catalog, bytes)?.key().clone())
}

/// The object digest covers the basis too, since the checkpoint digest covers only the inner root. `catalog` is the
/// root the object publishes; [`RootObject::stored`] refuses an object whose content names another.
pub fn root_object(db: Uuid, through: Lsn, publisher: u64, catalog: [u8; 32], bytes: &[u8]) -> Result<Passthrough> {
    Ok(Passthrough::root_object(db, &RootName::Own { position: through.0, publisher, catalog, digest: root_digest(bytes) })?)
}

/// The prefix every root object of `db` at `through` is named under, whichever writer published it.
fn position_prefix(db: Uuid, through: Lsn) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{:020}", roots_prefix_key(db)?, through.0))?)
}

/// The position a root object's name records, `None` for a key that names no root object of `db`.
pub fn root_key_position(db: Uuid, key: &ObjectKey) -> Option<Lsn> {
    named_root(db, key).map(|(position, _)| position)
}

/// The position `key` records, for a key listed or registered under the roots of `db`. A name of another form is refused:
/// passing over it would answer that a database whose roots this node cannot name has none.
pub fn require_root_key(db: Uuid, key: &ObjectKey) -> Result<Lsn> {
    root_key_position(db, key).ok_or_else(|| Anomaly::from_code(
        crate::errors::ROOT_FORMAT, format!("The name of root object {key} is not known to this node"),
    ))
}

/// Every listed root object of `db`, by name. All listings of roots go through [`require_root_key`].
pub async fn root_keys(store: &UnitStore, db: Uuid) -> Result<Vec<ObjectKey>> {
    Ok(root_keys_listing(store, db).await?.into_value())
}

/// [`root_keys`] as a deletion takes them: a root that it does not name had no listed object.
pub async fn root_keys_listing(store: &UnitStore, db: Uuid) -> Result<rtdb_blob::Listing<Vec<ObjectKey>>> {
    let listing = store.listing(&roots_prefix_key(db)?).await?;
    for object in listing.iter() {
        require_root_key(db, &object.key)?;
    }
    Ok(listing.map(|objects| objects.into_iter().map(|object| object.key).collect()))
}

/// The stored bytes of the listed root `key`, or `None` where collection closed its name. Such an object is on its way out, or
/// a send that outlived the close stored it, and files that it names can be gone. Every reader of a listed root comes
/// through here, so none takes a late root. The name has a register of its own, apart from the root register of the
/// database, so the answer stands where that one is lost. The name is asked after the read: an object that arrived late is
/// read after the close.
pub async fn read_open_root(store: &UnitStore, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Option<Bytes>> {
    let bytes = store.read_object(key, read).await?;
    if store.name_is_closed(key).await? {
        tracing::debug!(object = %key, "Passing over a root object whose name is closed");
        return Ok(None);
    }
    Ok(Some(bytes))
}

/// The root a publication's name records, as the register names it; `None` for a birth root and for a key
/// that names no root object of `db`. It needs no read, so it also answers for an object that cannot be read or decoded.
/// [`RootObject::stored`] admits an object only under the name its content gives, so an object that opens is this root.
pub fn root_key_identity(db: Uuid, key: &ObjectKey) -> Option<rtdb_reclaim_ledger::collection::RegisteredRoot> {
    let (position, catalog) = named_root(db, key)?;
    Some((position.0, catalog?))
}

/// Whether `key` names a birth root of `db`.
fn names_birth(db: Uuid, key: &ObjectKey) -> bool {
    matches!(named_root(db, key), Some((_, None)))
}

/// The position and the catalog that `key` names. A birth root stands at position zero and names no catalog.
fn named_root(db: Uuid, key: &ObjectKey) -> Option<(Lsn, Option<[u8; 32]>)> {
    read_name(db, key).map(|name| match name {
        RootName::Birth => (Lsn(0), None),
        RootName::Own { position, catalog, .. } => (Lsn(position), Some(catalog)),
    })
}

/// What `key` says as the name of a root object of `db`.
fn read_name(db: Uuid, key: &ObjectKey) -> Option<RootName> {
    let name = key.as_str().strip_prefix(roots_prefix_key(db).ok()?.as_str())?.strip_prefix('/')?;
    root_name::read(name.as_bytes())
}

/// How a by-position lookup names the root object it wants: the digest of its root bytes, the cut that a head or a
/// checkpoint states, the catalog root a `RootPublish` names, or that whole `RootPublish`. Two objects at one position can carry one catalog
/// under different publications, so only [`Self::Publication`] tells a published object from an overtaken twin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootNamed<'a> {
    Object(Digest32),
    Cut(&'a SealedCut),
    Catalog([u8; 32]),
    Publication(&'a RootPublish),
    /// Any image that carries a checkpoint.
    Checkpointed,
}

impl RootNamed<'_> {
    fn names(self, image: &ColdImage) -> Result<bool> {
        Ok(match self {
            Self::Cut(cut) => image.cut() == *cut,
            Self::Object(digest) => root_digest(&image.root) == digest,
            Self::Catalog(digest) => matches!(image.decode()?, ColdRoot::Root(root)
                if stands_as((root.root_publish.through.0, root.root_publish.root), image.through.0, (image.through.0, digest))),
            Self::Publication(publish) => matches!(image.decode()?, ColdRoot::Root(root) if root.root_publish == *publish),
            Self::Checkpointed => image.basis.own_checkpoint().is_some(),
        })
    }
}

/// The root that survives `db` whatever its keepers lose (IDEAL §0.2, Logkeeper's ruling 5): its newest owned root, or,
/// with none, its birth root. The loss of `db` rests on the checkpoint in its basis, and on no record where that is a birth.
/// `None` before its birth root is written.
///
/// Only a root `db` owns by record is eligible ([`newest_owned_root`]). A root object's presence, position and certificate
/// prove that its cut committed, not that the root was published: an erase that overtakes a cut leaves a certified
/// object behind, beside its replacement or above every published root, and its files may hold what the erase hides. The same set holds every root a fork child can be born from
/// ([`retained::RegisteredRetainedRoot::pin_fork`]), so the point never falls below a child's birth, where the child
/// would keep history the loss successor lacks.
pub async fn durable_point(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    if let Some(image) = newest_owned_image(store, db).await? { return Ok(Some(image)); }
    let Some(birth) = birth_object(store, db).await? else { return Ok(None); };
    if birth.basis.own_checkpoint().is_some() { return Err(malformed("a birth root object is not on a birth basis")); }
    Ok(Some(birth))
}

/// The newest of the roots `db` owns by record: each one its root register publishes and each one a live fork edge of its lineage
/// manifest admitted. A pending root is not owned, nor is an edge's provisional pin: no child is born from a pin before
/// it is admitted, and [`retained::RegisteredRetainedRoot::require_published`] refuses it at a birth. Every root a fork of `db` can be born from is among them when it pins
/// ([`retained::RegisteredRetainedRoot::pin_fork`]); only a publisher under `db`'s writer epoch, which the register fences, adds to the register.
async fn newest_owned_root(store: &UnitStore, db: Uuid) -> Result<(Option<OwnedRoot>, Option<RootRegister>)> {
    let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).read_root_register(db).await?;
    let published: BTreeSet<_> = register.iter().flat_map(|register| register.root_published()).collect();
    let edges = rtdb_lineage::lineage::lineage(store, db).await?.edges;
    let owned = owned_roots(&published, edges.values().flat_map(|edge| edge.roots.iter().copied()));
    Ok((newest_owned(&owned), register))
}

/// Each root that is published or pinned, once, by position and digest.
fn owned_roots(
    published: &BTreeSet<(u64, [u8; 32])>, pinned: impl IntoIterator<Item = (u64, [u8; 32])>,
) -> Vec<OwnedRoot> {
    let roots: BTreeSet<_> = published.iter().copied().chain(pinned).collect();
    roots.into_iter()
        .map(|(through, digest)| OwnedRoot { through, registered: published.contains(&(through, digest)), digest })
        .collect()
}

/// The newest root `db` owns ([`newest_owned_root`]) on its checkpoint, or `None` when `db` owns
/// none. An owned root whose object carries no checkpoint is malformed, so it cannot lower the point. An owned root
/// whose object cannot be found refuses `BASIS_UNRETAINED`
/// while it is still the newest one: the point would otherwise fall below a root a child may have been born from. A root
/// retired between the two reads no longer constrains the point (13 C05-3). The search then starts over from the later
/// read, since the publication that retired the root can stand above every root of the earlier one.
async fn newest_owned_image(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    owned_since(store, db, newest_owned_root(store, db).await?).await
}

/// [`newest_owned_image`] from what `earlier` read of the records, which may have changed since.
async fn owned_since(
    store: &UnitStore, db: Uuid, earlier: (Option<OwnedRoot>, Option<RootRegister>),
) -> Result<Option<ColdImage>> {
    let (mut newest, mut register) = earlier;
    while let Some(OwnedRoot { through, digest, .. }) = newest {
        let catalog = RootNamed::Catalog(digest);
        let selector = register.as_ref().and_then(|r| r.publication((through, digest))).and_then(|entry| entry.object())
            .map_or(catalog, RootNamed::Object);
        let keys = object_keys_at(store, db, Lsn(through)).await?;
        let Some(image) = select_image(store, db, keys, Some(selector)).await? else {
            (newest, register) = reload_missing_owned(store, db, through, digest).await?;
            continue;
        };
        // An unsealed candidate already passed this exact catalog selector.
        if matches!(selector, RootNamed::Object(_)) && !catalog.names(&image)? {
            return Err(malformed("the selected seal names another catalog"));
        }
        carried_checkpoint(&image, Lsn(through))?.ok_or_else(|| malformed("an owned root has no checkpoint"))?;
        return Ok(Some(image));
    }
    Ok(None)
}

async fn reload_missing_owned(
    store: &UnitStore, db: Uuid, through: u64, digest: [u8; 32],
) -> Result<(Option<OwnedRoot>, Option<RootRegister>)> {
    let later = newest_owned_root(store, db).await?;
    if still_owned((through, digest), later.0.map(|root| (root.through, root.digest))) {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, format!(
            "{db} owns the root at {through} that a fork may be born from, but its root object cannot be read; \
             its durable point cannot be placed below it",
        )));
    }
    Ok(later)
}

/// The checkpoint the root object `image` at `through` carries for exactly its own bytes, or `None` when it carries
/// none. A checkpoint naming another position or other root bytes is malformed.
fn carried_checkpoint(image: &ColdImage, through: Lsn) -> Result<Option<&Checkpoint>> {
    let checkpoint = image.basis.own_checkpoint();
    let certified = checkpoint.map(|checkpoint| (checkpoint.through.0, names_root(checkpoint, &image.root)));
    match beside(certified, through.0) {
        Beside::Own => Ok(checkpoint),
        Beside::Absent => Ok(None),
        Beside::Foreign => Err(malformed("a root object's checkpoint names another position or other root bytes")),
    }
}

/// The newest root object of `db`, found by one listing: a root it cut, or the birth root it was created with.
pub async fn newest_object(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    newest_object_through(store, db, None).await
}

/// The newest root object of `db` at or below the log position `through`, or the newest of all without one: the
/// highest position, and at it the newest publisher's.
pub async fn newest_object_through(store: &UnitStore, db: Uuid, through: Option<Lsn>) -> Result<Option<ColdImage>> {
    let keys = root_keys_through(store, db, through).await?;
    select_image(store, db, keys, None).await
}

/// The newest root object of `db` at or below `through` that recovery may replay from: a root the register still
/// supplies ([`RootRegister::supplies`]), or a birth root. An upload the register released can lack files collection
/// already deleted while its own object is still listed, and a root below it holds the log tail it needs. Without a
/// register nothing was staged or released, and every object whose name is open qualifies ([`read_open_root`]).
///
/// The listing precedes the register read. A writer registers a root before it writes the object, so a listed root
/// the register lacks was released.
///
/// A damaged object is passed over, and the [`ReplayBase`] says so to every caller. Below it only a root whose files are still kept
/// answers: one the register holds, or a birth root while the register publishes none or where the birth was empty. Whether
/// the log above that root is whole is for the caller's walk or scan to show.
pub async fn newest_replay_base(store: &UnitStore, db: Uuid, through: Option<Lsn>) -> Result<ReplayBase> {
    let keys = root_keys_through(store, db, through).await?;
    let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).read_root_register(db).await?;
    Ok(ReplayBase(select_listed(store, db, keys, None, register.as_ref()).await?))
}

/// The root a replay can start from, and why a newer one was passed over. Neither can be taken without the other: the older
/// root holds none of the records between the two.
pub struct ReplayBase(Found<ColdImage, Anomaly>);

impl ReplayBase {
    /// The newest root, for a caller that takes it for the whole of what is stored. A newer object that does not open refuses.
    pub fn undamaged(self) -> Result<Option<ColdImage>> { self.0.undamaged() }

    /// The newest root that opens, and the refusal of the newest one that was passed over for it. Only a caller that reads every
    /// record above the older root may go on from it.
    pub fn or_older(self) -> (Option<ColdImage>, Option<Anomaly>) { self.0.or_older() }
}

/// The listed root keys of `db` at or below `through`, newest position first and at one position the newest publisher's.
async fn root_keys_through(store: &UnitStore, db: Uuid, through: Option<Lsn>) -> Result<Vec<ObjectKey>> {
    let mut keys = root_keys(store, db).await?;
    let limit = through.map(|lsn| lsn.0);
    keys.retain(|key| roots_step::key_within_through(root_key_position(db, key).map(|p| p.0), limit));
    keys.sort_by(|a, b| b.as_str().cmp(a.as_str()));
    Ok(keys)
}

/// The root object of `db` at `through` that `named` names, with its basis.
pub async fn object_at(store: &UnitStore, db: Uuid, through: Lsn, named: RootNamed<'_>) -> Result<ColdImage> {
    let keys = object_keys_at(store, db, through).await?;
    if let Some(image) = select_image(store, db, keys, Some(named)).await? {
        return Ok(image);
    }
    Err(rtdb_blob::error::Error::MissingObject(position_prefix(db, through)?.as_str().to_owned()).into())
}

#[allow(clippy::expect_used, reason = "Its callers take only keys listed under the root prefix of a database, which ends in a slash.")]
fn publication_prefix(key: &ObjectKey) -> &str {
    key.as_str().rsplit_once('/').expect("a root key includes its database").0
}

fn sealed(image: &ColdImage) -> bool {
    image.basis.own_checkpoint().is_some_and(|checkpoint| matches!(checkpoint.evidence, rtdb_log::physical::CheckpointEvidence::Sealed { .. }))
}

/// The image [`select_listed`] finds among all of `keys`. A damaged object is refused unless another object answers.
async fn select_image(
    store: &UnitStore, db: Uuid, keys: Vec<ObjectKey>, named: Option<RootNamed<'_>>,
) -> Result<Option<ColdImage>> {
    select_listed(store, db, keys, named, None).await?.any()
}

/// Whether `root` is an unambiguous replay base under `held`.
/// Once `held` publishes a winner at `root.0`, only that published winner qualifies; losing pending uploads kept so
/// erase jobs reach their files cannot shadow it. While `held` holds `root` pending with no published winner at
/// `root.0`, it qualifies only as the sole pending upload at that cut: multiple pending uploads mean an overtaken
/// attempt shares the position, and because no root at `root.0` is covered yet, the log retains every record back
/// to the previous covered root.
fn replay_base_unambiguous(held: &RootRegister, root: rtdb_reclaim_ledger::collection::RegisteredRoot) -> bool {
    let winner = held.root_published().find(|published| published.0 == root.0).map(|winner| winner == root);
    let pending = held.holds(root).then(|| held.pending().iter().filter(|pending| pending.0 == root.0).count());
    durable_roots_w33_step::is_replay_base(winner, pending)
}

/// Keys arrive newest first. Only the matching publisher's siblings can supersede its committed checkpoint.
/// `held` skips every root it no longer supplies. A birth root has no root of this database to release.
async fn select_listed(
    store: &UnitStore, db: Uuid, keys: Vec<ObjectKey>, named: Option<RootNamed<'_>>, held: Option<&RootRegister>,
) -> Result<Found<ColdImage, Anomaly>> {
    let mut search = RootSearch::new();
    for key in keys {
        if search.best_key().is_some_and(|best| publication_prefix(best) != publication_prefix(&key)) {
            break;
        }
        if let Some(held) = held
            && let Some(root) = root_key_identity(db, &key)
            && !replay_base_unambiguous(held, root)
        {
            continue;
        }
        let standing = held.and_then(|held| root_key_identity(db, &key).map(|root| Standing::of(held.holds(root), held.supplies(root))));
        if !search.opens(standing) {
            continue;
        }
        let opened = match read_listed(store, &key, named.is_some()).await {
            Listed::Open(bytes) => RootObject::stored(db, &key, &bytes),
            Listed::Gone(_) => continue,
            Listed::Unread(error) => return Err(error.into()),
        };
        let image = match opened {
            Ok(image) => image,
            Err(error) => {
                warn_damaged(db, &key, &error);
                search.pass_damaged(error.with_context("object", key.to_string().into()));
                continue;
            }
        };
        if let Some(named) = named && !named.names(&image)? {
            continue;
        }
        let published = held.is_some_and(|held| held.root_published().next().is_some());
        if search.needs_empty_birth(names_birth(db, &key), published) && !matches!(image.decode()?, ColdRoot::Empty { .. }) {
            continue;
        }
        let sealed = sealed(&image);
        if search.offer(key, image, sealed) {
            break;
        }
    }
    Ok(search.found())
}

/// Reads the whole root object at `key` ([`listed`]).
async fn read_listed(store: &UnitStore, key: &ObjectKey, gone_since: bool) -> Listed<Bytes, rtdb_blob::error::Error> {
    listed(match read_open_root(store, key, ObjectRead::Whole).await {
        Ok(Some(bytes)) => Read::Bytes(bytes),
        Ok(None) => Read::Closed,
        Err(error) => unread(error),
    }, gone_since)
}

fn unread<B>(error: rtdb_blob::error::Error) -> Read<B, rtdb_blob::error::Error> {
    match error {
        rtdb_blob::error::Error::MissingObject(_) => Read::Missing(error),
        _ => Read::Failed(error),
    }
}

fn warn_damaged(db: Uuid, key: &ObjectKey, error: &Anomaly) {
    tracing::warn!(database = %db, object = %key, code = %error.code.name, "A root object does not open");
}

/// Root keys at this position, newest publisher first. A name from the
/// admission directory alone needs a positive fresh head before it joins
/// the listing. Only the subsequent checked body read supplies evidence.
pub async fn object_keys_at(store: &UnitStore, db: Uuid, through: Lsn) -> Result<Vec<ObjectKey>> {
    let prefix = position_prefix(db, through)?;
    let admitted = store.unsettled_admissions(&prefix).await?;
    let mut keys = BTreeSet::new();
    for object in store.list(Some(&prefix)).await? {
        if require_root_key(db, &object.key)? == through { keys.insert(object.key); }
    }
    probe_admitted_keys(store, db, through, admitted, &mut keys).await?;
    Ok(keys.into_iter().rev().collect())
}

async fn probe_admitted_keys(
    store: &UnitStore, db: Uuid, through: Lsn, admitted: impl IntoIterator<Item = ObjectKey>, keys: &mut BTreeSet<ObjectKey>,
) -> Result<()> {
    for key in admitted {
        let action = roots_step::admitted_key_action(require_root_key(db, &key)? == through, keys.contains(&key));
        if matches!(action, roots_step::AdmittedKeyAction::Skip) { continue; }
        match listed(store.head_fresh(&key).await.map_or_else(unread, Read::Bytes), true) {
            Listed::Open(_) => { keys.insert(key); }
            Listed::Gone(_) => continue,
            Listed::Unread(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// The birth root of `db`.
pub async fn birth_object(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    open_birth(store, db).await?.transpose()
}

/// [`birth_object`], with the damage of an object that is stored and does not open apart from a read that failed.
pub async fn open_birth(store: &UnitStore, db: Uuid) -> Result<Option<Result<ColdImage>>> {
    let path = birth_object_path(db)?;
    match read_listed(store, path.key(), true).await {
        Listed::Open(bytes) => Ok(Some(RootObject::stored(db, path.key(), &bytes).inspect_err(|error| warn_damaged(db, path.key(), error)))),
        Listed::Gone(_) => Ok(None),
        Listed::Unread(error) => Err(error.into()),
    }
}

/// The birth object of `child` for a caller that reports `child` as born. An object can land after the birth was refused for
/// good and its fork edge let the files go, so the register answers and not the object ([`put_birth_root`]). An open birth
/// is confirmed here, since its attempt may have stopped after the put. A refused or disposed child is an error.
pub async fn born_object(store: &UnitStore, child: Uuid) -> Result<Option<ColdImage>> {
    let Some(birth) = birth_object(store, child).await? else { return Ok(None) };
    rtdb_lineage::lineage::confirm_birth(store, child).await?;
    Ok(Some(birth))
}

/// The newest root object of `db` that opens, decoded: a root it cut, or the birth root it was created with. `None` says
/// that no object is listed, and an error inside `Some` that objects are and none opens. The position is a lower bound: a
/// damaged object may stand above it.
pub async fn newest_readable(store: &UnitStore, db: Uuid) -> Result<Option<Result<ColdRoot>>> {
    let keys = root_keys_through(store, db, None).await?;
    let (image, damaged) = select_listed(store, db, keys, None, None).await?.or_older();
    Ok(image.map(|image| image.decode()).or_else(|| damaged.map(Err)))
}

/// [`newest_readable`], refusing a database none of whose root objects opens.
pub async fn newest_cold(store: &UnitStore, db: Uuid) -> Result<Option<ColdRoot>> {
    newest_readable(store, db).await?.transpose()
}

/// The newest root `db` cut itself, found by one listing; `None` before its first.
pub async fn newest_root(store: &UnitStore, db: Uuid) -> Result<Option<RootRef>> {
    Ok(match newest_cold(store, db).await? {
        Some(ColdRoot::Root(root)) => Some(root),
        Some(ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_)) | None => None,
    })
}

/// Registers, under `authority`, the root a wake of `db` continued from `parked`, the checkpoint its open segment's genesis
/// names. The parked head published that root, and a park or a wake that stopped before its register write left it
/// pending. A checkpoint whose root object names no root of `db`'s own is malformed, and a cut whose registered winner is
/// another root is refused.
pub async fn register_woken_root(
    store: &UnitStore, db: Uuid, authority: rtdb_log::AppendAuthority, parked: &Checkpoint,
) -> Result<()> {
    let image = object_at(store, db, parked.through, RootNamed::Cut(&checkpoint_cut(parked))).await?;
    let registered = image.parked_publication(db)?;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
        .wake_checkpoint(db, authority, registered, parked)
        .await?.filter(|winner| *winner == registered).ok_or_else(retained::unregistered)?;
    Ok(())
}

/// The newest checkpoint any of `db`'s root objects carries, published or not: evidence that its cut committed, never
/// a root a loss, a fork, a drop or a handover may rest on ([`durable_point`], [`publication::PublishedCheckpoint`]).
/// Everything at or below any such checkpoint committed, so a damaged object above the one answered only makes the answer
/// lower.
pub async fn newest_checkpoint(store: &UnitStore, db: Uuid) -> Result<Option<Checkpoint>> {
    let keys = root_keys_through(store, db, None).await?;
    let image = select_image(store, db, keys, Some(RootNamed::Checkpointed)).await?;
    Ok(image.and_then(|image| image.basis.own_checkpoint().cloned()))
}

/// Every listed root object of `db`, oldest first, with its basis. An object that is gone or does not open keeps its place
/// with the reason, so a caller sees that it knows nothing of that root. One whose name is closed counts as gone.
pub async fn root_images(store: &UnitStore, db: Uuid) -> Result<Vec<(ObjectKey, Result<ColdImage>)>> {
    let keys = root_keys(store, db).await?;
    let mut objects = Vec::with_capacity(keys.len());
    for key in keys {
        let image = match read_listed(store, &key, true).await {
            Listed::Open(bytes) => RootObject::stored(db, &key, &bytes).inspect_err(|error| warn_damaged(db, &key, error)),
            Listed::Gone(error) => Err(error.unwrap_or_else(|| rtdb_blob::error::Error::MissingObject(key.to_string())).into()),
            Listed::Unread(error) => return Err(error.into()),
        };
        objects.push((key, image));
    }
    let sealed = |image: &Result<ColdImage>| image.as_ref().is_ok_and(sealed);
    objects.sort_by(|(a, left), (b, right)| publication_prefix(a).cmp(publication_prefix(b))
        .then_with(|| sealed(left).cmp(&sealed(right))).then_with(|| a.as_str().cmp(b.as_str())));
    Ok(objects)
}

/// [`root_images`], decoded.
pub async fn root_objects(store: &UnitStore, db: Uuid) -> Result<Vec<(ObjectKey, Result<ColdRoot>)>> {
    Ok(root_images(store, db).await?.into_iter().map(|(key, image)| (key, image.and_then(|image| image.decode()))).collect())
}

/// The publication a root's body ends with. Another build's fold encoder keeps its own refusal.
fn named_publication(bytes: &[u8], absent: &str) -> Result<RootPublish> {
    crate::sections::RootPublish::try_decode(bytes).map(|publish| publish.0)
        .map_err(|error| if error.code == crate::errors::FOLD_ENCODER { error } else { malformed(absent) })
}

fn require_format(bytes: &mut &[u8]) -> Result<()> {
    match take_u8(bytes)? {
        FORMAT => Ok(()),
        format => Err(Anomaly::from_code(crate::errors::ROOT_FORMAT, format!("Root format {format} is not known to this node"))),
    }
}

fn take_u8(bytes: &mut &[u8]) -> Result<u8> {
    let mut input = Reader::new(*bytes);
    let byte = input.u8().map_err(|_| malformed("a root is truncated"))?;
    *bytes = input.left();
    Ok(byte)
}

/// A window a database may be born with: more than zero and at most [`MAX_HISTORY_WINDOW`]. Only the absolute bound is
/// storage's; a tier's cap is the control plane's.
pub fn birth_window(window: Duration) -> Result<Duration> {
    if !window_admitted(window.as_nanos(), MAX_HISTORY_WINDOW.as_nanos()) {
        return Err(Anomaly::from_code(
            crate::errors::HISTORY_WINDOW,
            format!("A database is born with a history window of more than zero and at most {} s", MAX_HISTORY_WINDOW.as_secs()),
        ));
    }
    Ok(window)
}

fn window_micros(window: Duration) -> Result<u64> {
    u64::try_from(birth_window(window)?.as_micros()).map_err(|_| malformed("a birth window exceeds the microsecond range"))
}

fn decoded_window(micros: u64) -> Result<Duration> {
    birth_window(Duration::from_micros(micros)).map_err(|_| malformed("a birth window is out of bounds"))
}

pub fn malformed(detail: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_MALFORMED, format!("Malformed root: {detail}"))
}

/// Writes a database's birth root, a fork child's `ForkRoot` on its `Fork` basis or an empty database's root on
/// `Empty`, as its root object at key position zero, before its head is created: the head names the root by digest
/// alone, and whoever opens it finds the bytes, and the window they carry, here.
/// Its birth record goes first: it outlives this object, and is what places it in a fork family.
/// Like every root object it carries no upload tag; collection retires it once the child has a root at or below its
/// read floor, and the child's disposal sweeps it otherwise.
/// Until the child cuts a root of its own, collection walks the parent's root it names, so the pages it reads through
/// stay whether or not the parent's fork edge remains.
/// The child is recorded in both lineage manifests first, so a pass over the parent's lineage finds it from the moment
/// its birth root can name anything.
/// A regional replacement's `Imported` root joins the fork family its binding names, which was founded in another Cell;
/// it names no parent in this storage domain, so no lineage manifest records it, and its catalog is its own.
/// An in-Cell successor of a replacement that never flushed reads that replacement's imported catalog, which its birth
/// root reference keeps, however many such successors lie between.
/// The child's own manifest records the root that it is born on, with its digest ([`BornOn`]). It takes one and never another, so
/// an attempt that comes later with another root is refused. That attempt has written its own reference by then, and every reader
/// of a reference takes the root from the manifest once the birth is admitted.
/// A child that borrows a catalog is admitted in three steps: its reference, then a check that the catalog was still kept
/// when the reference became durable, then its parent in its own manifest. The manifest is one register, so a birth is
/// either admitted or refused for good ([`rtdb_lineage::lineage::refuse_birth`]), and the birth object follows admission.
/// A repeat with the same bytes is a completed retry.
/// An attempt can stop through the whole life and disposal of `child`, which another attempt bore. Its writes then
/// follow the last sweep, so it reads the manifest once more after them, takes its birth record back and is refused. It has no
/// right to delete an object: the disposal and the timer of the attempt remove a late birth root and close its name.
///
/// Between admission and the birth object only the parent's fork edge keeps the files of a borrowed catalog, because the
/// child has no root to count. The child is born when its register says so ([`rtdb_lineage::lineage::confirm_birth`]), which
/// follows the object. An edge goes only after that register was settled, for the birth or against it, so an attempt that
/// stalls past the deadline of its edge, or whose put lands after it gave up, stores an object that nobody reports as born.
/// Whoever finds the object asks [`born_object`] and not [`birth_object`].
pub async fn put_birth_root(
    store: &UnitStore, child: Uuid, cold: &ColdImage,
    witnessed: Option<Witnessed>,
) -> Result<()> {
    let root = cold.decode()?;
    let (object, bytes) = cold.named_object(child, None)?;
    let birth = birth_of(&root)?;
    let parent = birth.parent();
    require_birth_open(store, child, parent).await?;
    let settled = birth_object(store, child).await?.is_some_and(|birth| birth.object() == cold.object());
    if roots_step::birth_source_required(settled, matches!(root, ColdRoot::Imported(_) | ColdRoot::Empty { lost: Some(_), .. })) {
        require_birth_source(store, child, &root, &cold.basis).await?;
    }
    let version = match birth.begins() {
        Begins::At(version) => version,
        // The birth object is published only after the selected version is written to the child's manifest.
        Begins::Selected(_) if settled => rtdb_lineage::lineage::lineage(store, child).await?.born_of
            .map(|parent| Version(parent.source_through)).ok_or_else(retained::unregistered)?,
        Begins::Selected(fork) => registered_fork_version(store, cold, fork).await?,
    };
    if !settled && let Some(parent) = parent
        && !rtdb_lineage::lineage::has_child(store, parent, child).await?
    {
        rtdb_lineage::lineage::require_fork_cut(store, parent, version.0).await?;
    }
    let t_birth_hi = witnessed.map(|witness| witness.upper());
    let borrowed = borrowed_catalog(child, &root);
    let born_on = BornOn {
        source: inherits(&root), borrowed: borrowed.map(|(owner, at, digest)| NamedRoot { owner, at, digest }),
    };
    let attempt = Attempt { follows: parent.is_some(), borrows: borrowed.is_some() };
    let mut done = Done::at_start(settled);
    while let Some(step) = attempt.next(done) {
        match step {
            Step::Place => { record_birth(store, child, &root).await?; }
            Step::Refer => if let Some((owner, at, digest)) = borrowed {
                rtdb_lineage::lineage::reference_birth_root(store, owner, child, at, digest).await?;
            },
            // What kept the catalog until now may have let it go before the reference was durable: a fork edge that its timer
            // or another attempt closed, or a lost birth that was released. Collection may then have passed without seeing the
            // reference, so the child is not born. Its manifest settles whether an earlier attempt already was, whose reference this is too.
            Step::Recheck => if let Err(refused) = require_birth_source(store, child, &root, &cold.basis).await {
                if refused.code == crate::errors::BASIS_RETIRED && let Some((owner, ..)) = borrowed {
                    rtdb_lineage::lineage::refuse_birth(store, owner, child).await?;
                }
                return Err(refused);
            },
            // Recording the parent admits the birth. From here the reference ends only with the child's disposal.
            Step::Admit => {
                let admitted = match birth {
                    Birth::Founder => Ok(()),
                    Birth::Successor { lost, .. } => {
                        rtdb_lineage::lineage::record_loss(store, lost, child, version.0, t_birth_hi, born_on).await
                    }
                    Birth::Fork { parent, fork } => {
                        rtdb_lineage::lineage::record_child(store, parent, child, fork.manifest_birth(version), t_birth_hi, born_on).await
                    }
                };
                if let Err(error) = admitted {
                    // If `child` was refused or admitted under another parent while this attempt held a reference under `owner`,
                    // `refuse_birth` drops only the losing `owner`'s reference and never touches the winning birth.
                    if roots_step::birth_admit_rollback(
                        borrowed.is_some(),
                        error.code == rtdb_lineage::errors::FORK_PARENT_CONFLICT,
                        error.code == rtdb_lineage::errors::LINEAGE_UNLINKED,
                    ) && let Some((owner, ..)) = borrowed
                    {
                        let _ = rtdb_lineage::lineage::refuse_birth(store, owner, child).await;
                    }
                    return Err(error);
                }
            }
            Step::Store => if let Err(refused) = object.write(store, bytes.clone()).await {
                let refused = Anomaly::from(refused);
                // Only a deletion closes the name, and the disposal of `child` can be the one. The register then says so. The mark of
                // that disposal refuses before it.
                if [rtdb_unit_store::retirement::ADMISSION_CLOSED, rtdb_unit_store::errors::CLAIMS_CLOSED].contains(&refused.code) {
                    require_birth_open(store, child, parent).await?;
                }
                return Err(refused);
            },
            Step::Confirm => if parent.is_some() {
                withdrawn(store, child, rtdb_lineage::lineage::confirm_birth(store, child).await).await?;
            } else {
                require_birth_open(store, child, parent).await?;
            },
        }
        done = done.and(step);
    }
    // §2.10-H.19 G7: the child is registered before its first slot read, and births are never refused by a fence
    // instance. An eraser's post-create scan finds it, or its first slot read follows the create and gates it by its
    // ancestry; its inherited versions lie at or below its parent's settled cut.
    Ok(())
}

/// How the birth on `root` joins the lineage. A root that a database cut after its birth is refused.
fn birth_of(root: &ColdRoot) -> Result<Birth<Uuid, &ForkRoot>> {
    let named = match root {
        ColdRoot::Empty { lost, .. } => Named::Stated { lost: *lost, at: Version(0) },
        ColdRoot::Imported(imported) => Named::Stated { lost: imported.lost, at: imported.birth_version() },
        ColdRoot::Fork(fork) => Named::Selected { parent: fork.parent, lost: root.lost(), fork },
        ColdRoot::Root(_) => return Err(Anomaly::from_code(
            crate::errors::BIRTH_ROOT, "Only a birth root, a fork child's or an empty database's, is written before its head",
        )),
    };
    Ok(Birth::of(named))
}

/// [`rtdb_lineage::lineage::require_birth_open`], which also takes back the birth record that an attempt wrote after `child` was disposed.
async fn require_birth_open(store: &UnitStore, child: Uuid, parent: Option<Uuid>) -> Result<()> {
    withdrawn(store, child, rtdb_lineage::lineage::require_birth_open(store, child, parent).await).await
}

async fn withdrawn(store: &UnitStore, child: Uuid, open: Result<()>) -> Result<()> {
    if let Err(refused) = &open && refused.code == rtdb_lineage::errors::LINEAGE_UNLINKED {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(store).withdraw_late_birth_record(child).await?;
    }
    open
}

/// The catalog of another database that `child`, born on `root`, reads until it publishes a root of its own, as its owner,
/// position and top-page digest. `None` when every file the birth names is the child's own.
fn borrowed_catalog(child: Uuid, root: &ColdRoot) -> Option<(Uuid, u64, [u8; 32])> {
    let files = match root {
        ColdRoot::Fork(fork) => Files::Fork { owner: fork.catalog_owner().as_u128(), shared: fork.shared.is_some() },
        ColdRoot::Imported(imported) => Files::Imported { owner: imported.owner.as_u128() },
        ColdRoot::Empty { .. } | ColdRoot::Root(_) => Files::None,
    };
    match (borrows(files, child.as_u128()), root) {
        (Borrows::Catalog, ColdRoot::Fork(fork)) => Some((fork.catalog_owner(), fork.catalog_at().0, fork.catalog_root().digest)),
        (Borrows::ParentRoot, ColdRoot::Fork(fork)) => Some((fork.parent, fork.at, fork.root)),
        (Borrows::Catalog, ColdRoot::Imported(imported)) => Some((imported.owner, 0, imported.root_publish.root)),
        _ => None,
    }
}

/// The rows that a child born on `root` has from its first moment. A filtered catalog was projected from the parent's root.
fn inherits(root: &ColdRoot) -> Inherits {
    match root {
        ColdRoot::Fork(fork) if fork.filtered.is_some() => {
            Inherits::Root(NamedRoot { owner: fork.parent, at: fork.at, digest: fork.root })
        }
        ColdRoot::Fork(fork) => {
            Inherits::Root(NamedRoot { owner: fork.catalog_owner(), at: fork.catalog_at().0, digest: fork.catalog_root().digest })
        }
        ColdRoot::Imported(imported) => {
            Inherits::Root(NamedRoot { owner: imported.owner, at: 0, digest: imported.root_publish.root })
        }
        ColdRoot::Empty { .. } => Inherits::Nothing,
        ColdRoot::Root(_) => Inherits::Unstated,
    }
}

/// Requires that something other than `child`'s own reference still keeps the catalog `child` borrows: the parent's root
/// register or an open fork edge, or for a successor of a database that never flushed, that database's own birth. The
/// successor of an empty database borrows no catalog and is compared with that birth too.
/// None of these holds a root again once it let the root go, so a refusal here is final for this catalog.
async fn require_birth_source(store: &UnitStore, child: Uuid, root: &ColdRoot, basis: &RootBasis) -> Result<()> {
    if let ColdRoot::Empty { lost: Some(lost), custody_edep, .. } = root {
        return registered_empty_loss(store, *lost, *custody_edep).await;
    }
    if borrowed_catalog(child, root).is_none() { return Ok(()); }
    match root {
        ColdRoot::Fork(fork) => match fork.cut {
            ForkCut::DeclaredLoss { lost, .. } if inherits_birth(fork.parent.as_u128(), Some(lost.as_u128())) => registered_inherited_loss(store, lost, fork, basis).await,
            _ => {
                let RootBasis::Fork { parent } = basis else { return Err(retained::unregistered()); };
                retained::RegisteredRetainedRoot::require_published(store, fork.parent, Lsn(fork.at), fork.root)
                    .await?.at_checkpoint(parent)?;
                Ok(())
            }
        },
        ColdRoot::Imported(imported) => registered_imported_loss(store, imported).await,
        ColdRoot::Empty { .. } | ColdRoot::Root(_) => Ok(()),
    }
}

/// A birth root that a declared loss hands on: the successor of the database that was born on it is born on it too.
trait HandedOn: PartialEq + Sized {
    fn witnessed(&self) -> HeadWitness;

    fn dependency(&self) -> Option<u64>;

    /// This root as the birth of the successor of `lost`, with the fields that `successor` states of its own birth.
    fn handed_on(self, lost: Uuid, successor: &Self) -> Self;
}

impl HandedOn for ForkRoot {
    fn witnessed(&self) -> HeadWitness { HeadWitness(self.witnessed_floor) }

    fn dependency(&self) -> Option<u64> { self.custody_edep }

    fn handed_on(self, lost: Uuid, successor: &Self) -> Self {
        Self {
            birth_time: successor.birth_time, custody_edep: successor.custody_edep,
            witnessed_floor: successor.witnessed_floor, ..self.after_loss(lost)
        }
    }
}

impl HandedOn for ImportedRoot {
    fn witnessed(&self) -> HeadWitness { HeadWitness(self.witnessed_floor) }

    fn dependency(&self) -> Option<u64> { self.custody_edep }

    fn handed_on(self, lost: Uuid, successor: &Self) -> Self {
        Self {
            lost: Some(lost), custody_edep: successor.custody_edep, witnessed_floor: successor.witnessed_floor, ..self
        }
    }
}

/// Requires `successor` to be `inherited`, the birth root of `lost`, as a declared loss hands it on, with a witnessed floor
/// and a custody dependency that are not below the inherited ones. The dependency of a birth stands in its root alone, so a
/// reader of the successor would never learn of a lower one: it takes what the root says.
fn require_handed_on<R: HandedOn>(inherited: R, lost: Uuid, successor: &R) -> Result<()> {
    if successor.witnessed().covers(inherited.witnessed()) && carries(inherited.dependency(), successor.dependency())
        && inherited.handed_on(lost, successor) == *successor
    {
        return Ok(());
    }
    Err(retained::unregistered())
}

/// Requires `lost` to be born empty with a custody dependency that is not above `dependency`, the one of its successor.
async fn registered_empty_loss(store: &UnitStore, lost: Uuid, dependency: Option<u64>) -> Result<()> {
    match birth_object(store, lost).await?.map(|image| image.decode()).transpose()? {
        Some(ColdRoot::Empty { custody_edep: inherited, .. }) if carries(inherited, dependency) => Ok(()),
        _ => Err(retained::unregistered()),
    }
}

/// Requires `successor` to be the birth of a successor of `lost`, an imported database that still reads the catalog its
/// image was projected into: its own, or through its reference that of the replacement it succeeds.
async fn registered_imported_loss(store: &UnitStore, successor: &ImportedRoot) -> Result<()> {
    let lost = successor.lost.ok_or_else(|| malformed("an imported catalog belongs to another database"))?;
    let disposed = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).disposal_admitted(lost).await?;
    let recorded = rtdb_lineage::lineage_secrets::has_birth(store, lost).await?;
    let published = retained::RegisteredRetainedRoot::newest_published(store, lost).await?.is_some();
    let birth = birth_object(store, lost).await?.map(|image| image.decode()).transpose()?;
    let Some(ColdRoot::Imported(inherited)) = birth.filter(|_| hands_on(disposed, recorded, published)) else { return Err(retained::unregistered()) };
    let owner = inherited.owner;
    let reads = (owner != lost).then_some((0, inherited.root_publish.root));
    let held = if reads.is_some() { rtdb_lineage::lineage::birth_root_reference(store, owner, lost).await? } else { None };
    if !is_kept(reads, held) { return Err(retained::unregistered()); }
    require_handed_on(inherited, lost, successor)
}

/// Opens the selected prefix before a new edge or birth reference can keep it alive.
async fn registered_fork_version(store: &UnitStore, cold: &ColdImage, fork: &ForkRoot) -> Result<Version> {
    if let ForkCut::DeclaredLoss { lost, .. } = fork.cut && inherits_birth(fork.parent.as_u128(), Some(lost.as_u128())) {
        registered_inherited_loss(store, lost, fork, &cold.basis).await?;
        return inherited_loss_version(store, lost).await;
    }
    let version = fork_catalog::read_version(fork.catalog_facts())
        .ok_or_else(|| malformed("a loss birth needs the selected version of its exact source root"))?;
    let RootBasis::Fork { parent } = &cold.basis else { return Err(retained::unregistered()); };
    let registered = retained::RegisteredRetainedRoot::require_published(store, fork.parent, Lsn(fork.at), fork.root).await?;
    let basis = registered.open_checkpoint_basis(store, parent).await?;
    let frontier = basis.cut().version();
    let owed_changed = basis.into_coverage().decode()?.owed() != fork.owed.as_slice();
    match roots_step::inherited_fork_obligations_match(!owed_changed, fork.frontier == frontier) {
        roots_step::ForkObligationCheck::OwedChanged => {
            return Err(malformed("a fork changed the obligations of its parent checkpoint"));
        }
        roots_step::ForkObligationCheck::FrontierMismatch => {
            if fork.frontier != frontier {
                return Err(malformed("a fork names another version than the one its parent root covers"));
            }
            return Err(malformed("a fork names another version than the one its parent root covers"));
        }
        roots_step::ForkObligationCheck::Valid => {}
    }
    Ok(Version(version))
}

/// Requires `fork` to be the birth of a successor of `lost`, which still reads the catalog it was itself born on.
async fn registered_inherited_loss(store: &UnitStore, lost: Uuid, fork: &ForkRoot, basis: &RootBasis) -> Result<()> {
    let birth = retained::RegisteredForkBirth::current(store, lost).await?.ok_or_else(retained::unregistered)?;
    if basis != &birth.image().basis {
        return Err(retained::unregistered());
    }
    require_handed_on(birth.fork().clone(), lost, fork)
}

async fn inherited_loss_version(store: &UnitStore, lost: Uuid) -> Result<Version> {
    rtdb_lineage::lineage::lineage(store, lost).await?
        .born_of.map(|parent| Version(parent.source_through))
        .ok_or_else(|| malformed("an unflushed loss inherits a fork whose birth cut is missing"))
}

/// Writes the root a declared-loss successor of `lost`, which no checkpoint covers, is born on, before the cell adopts
/// or creates its head, and returns it on `lost`'s own birth basis.
/// A fork child's successor inherits `lost`'s fork root, cut `DeclaredLoss` naming `lost`, on the same
/// `Fork { parent }`. It opens no edge on that parent, which never lists it as a child: `lost`'s birth reference
/// holds the catalog until the successor's own does ([`put_birth_root`]). One created empty is created empty again,
/// naming `lost` too.
/// A regional replacement's successor inherits its imported root, naming `lost` and reading `lost`'s imported catalog.
/// Each is recorded in `lost`'s manifest as born of its declared loss, and joins `lost`'s fork family.
pub async fn put_unflushed_loss_successor(
    store: &UnitStore, lost: Uuid, successor: Uuid, witnessed: Witnessed, custody_edep: Option<u64>,
) -> Result<ColdImage> {
    let birth = birth_object(store, lost).await?.ok_or_else(|| malformed("the lost database has no birth root"))?;
    let cold = match (birth.decode()?, &birth.basis) {
        (ColdRoot::Empty { window, terms, lineage_policy, census, custody_edep: inherited, .. }, RootBasis::Empty) =>
            ColdImage::of(&ColdRoot::Empty { window, terms, lost: Some(lost), lineage_policy, census, custody_edep: roots_step::unflushed_loss_custody(inherited, custody_edep) }, RootBasis::Empty)?,
        (ColdRoot::Fork(mut fork), RootBasis::Fork { .. }) => {
            fork.birth_time = witnessed.upper();
            fork.custody_edep = roots_step::unflushed_loss_custody(fork.custody_edep, custody_edep);
            fork.witnessed_floor = inherited_bound(fork.witnessed_floor, Some(witnessed.lower()));
            ColdImage::of(&ColdRoot::Fork(fork.after_loss(lost)), birth.basis.clone())?
        }
        (ColdRoot::Imported(imported), RootBasis::Empty) => {
            let custody_edep = roots_step::unflushed_loss_custody(imported.custody_edep, custody_edep);
            let witnessed_floor = inherited_bound(imported.witnessed_floor, Some(witnessed.lower()));
            ColdImage::of(&ColdRoot::Imported(ImportedRoot { lost: Some(lost), custody_edep, witnessed_floor, ..imported }), RootBasis::Empty)?
        }
        _ => return Err(malformed("a birth root object is not on its birth basis")),
    };
    put_birth_root(store, successor, &cold, Some(witnessed)).await?;
    Ok(cold)
}

/// Records `database`'s place in its fork family from the root it is born on, before that root or its head is
/// written: a fork child's parent, `database` itself for one created empty, or the founder in another Cell a regional
/// replacement inherits, whose import already recorded the region it came from. A repeat is a completed retry.
async fn record_birth(store: &UnitStore, database: Uuid, root: &ColdRoot) -> Result<()> {
    let descent = birth_descent(root);
    let recorded = match root {
        ColdRoot::Imported(ImportedRoot { lost: Some(lost), .. }) => Some(rtdb_lineage::lineage_secrets::lineage_of(store, *lost).await?.as_u128()),
        _ => None,
    };
    apply_birth_family(store, database, family_of(database.as_u128(), descent, recorded)).await
}

fn birth_descent(root: &ColdRoot) -> Descent {
    match root {
        ColdRoot::Empty { lost: None, .. } => Descent::Alone,
        ColdRoot::Empty { lost: Some(lost), .. } => Descent::After(lost.as_u128()),
        ColdRoot::Fork(fork) => Descent::After(fork.parent.as_u128()),
        ColdRoot::Imported(imported) => Descent::Imported { founder: imported.binding.lineage.as_u128(), lost: imported.lost.is_some() },
        ColdRoot::Root(_) => Descent::Cut,
    }
}

async fn apply_birth_family(
    store: &UnitStore, database: Uuid, decision: std::result::Result<Family, Stray>,
) -> Result<()> {
    match decision {
        Ok(Family::Founds) => rtdb_lineage::lineage_secrets::write_birth(store, database, database).await,
        Ok(Family::Joins(member)) => rtdb_lineage::lineage_secrets::write_birth(store, database, Uuid::from_u128(member)).await,
        Ok(Family::Inherits(founder)) => rtdb_lineage::lineage_secrets::rejoin_birth(store, database, Uuid::from_u128(founder)).await,
        Err(Stray::Cut) => Err(Anomaly::from_code(crate::errors::BIRTH_ROOT, "A database is born only on an empty root or a fork root")),
        Err(Stray::OtherFamily) => Err(malformed("an imported loss successor names another fork family than its predecessor")),
        Err(Stray::Itself) => Err(Anomaly::from_code(rtdb_lineage::errors::FORK_PARENT_CONFLICT, "A fork child needs a distinct parent")),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use rtdb_log::AppendAuthority;
    use rtdb_reclaim_ledger::collection::WriterRoots;

    use super::*;
    use super::root_layout::{STAMPED_BIRTH, WITNESSED_FLOOR};

    fn terms() -> BirthTerms {
        BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) }
    }

    #[tokio::test]
    async fn an_unflushed_loss_carries_the_exact_birth_cut_below_the_checkpoint() {
        use rtdb_lineage::{lineage, lineage::Birth};

        let store = rtdb_unit_store::memory::units();
        let [parent, lost] = [1, 2].map(Uuid::from_u128);
        lineage::record_child(&store, parent, lost, Birth::Fork { at: 5, as_of: Some(11) }, None, lineage::BornOn::default()).await.unwrap();
        assert_eq!(inherited_loss_version(&store, lost).await.unwrap(), Version(5));
    }

    #[test]
    fn the_newest_owned_root_is_the_highest_and_a_registered_one_before_one_only_an_edge_keeps() {
        let published = BTreeSet::from([(4, [1; 32]), (9, [2; 32])]);
        let owned = |pinned: &[(u64, [u8; 32])]| owned_roots(&published, pinned.iter().copied());
        let newest = |pinned: &[(u64, [u8; 32])]| newest_owned(&owned(pinned)).map(|root| (root.through, root.digest));
        assert_eq!(newest(&[]), Some((9, [2; 32])));
        assert_eq!(newest(&[(9, [7; 32])]), Some((9, [2; 32])),
            "a superseded copy a fork still pins never outranks the published root at its position");
        assert_eq!(newest(&[(12, [0; 32])]), Some((12, [0; 32])), "a fork's root above every registered one is the point");
        assert_eq!(owned(&[(9, [2; 32])]).len(), 2, "a root both own is one candidate");
        assert_eq!(newest_owned(&[]), None);
    }

    fn root_publish(through: u64) -> RootPublish {
        RootPublish {
            frontier: Version(through), through: rtdb_value::coord::Lsn(through), root: [3; 32], chain: [4; 32], fold: [5; 32],
            t_through: Timestamp(17),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        }
    }

    #[test]
    fn roots_round_trip_through_their_reference_bytes() {
        let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
        history.publish(4, (1, [1; 32])).unwrap();
        history.cover(5, 4, (1, [1; 32])).unwrap();
        history.publish(8, (6, [2; 32])).unwrap();
        let root = ColdRoot::Root(RootRef { history: history.checkpoint(9, &BTreeSet::new()), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 3, owed: Vec::new() });
        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head,
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None,
            owed: Vec::new(), custody_edep: None, witnessed_floor: None,
        };
        let as_of = ColdRoot::Fork(ForkRoot {
            cut: ForkCut::Exact { position: 4, time: Timestamp(5), cap: Some(Timestamp(6)), valid_time: None },
            shared: Some(CappedFork { owner: Uuid::from_u128(3), digest: [3; 32], time: Timestamp(5) }),
            ..fork.clone()
        });
        let bitemporal = ColdRoot::Fork(ForkRoot {
            cut: ForkCut::Exact { position: 4, time: Timestamp(5), cap: Some(Timestamp(6)), valid_time: Some(Timestamp(77)) },
            shared: None,
            ..fork.clone()
        });
        let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: Uuid::from_u128(9), inherited: None }, ..fork.clone() });
        let empty_loss = ColdRoot::Empty { window: DAY, terms: terms(), lost: Some(Uuid::from_u128(9)), lineage_policy: LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None };
        let filtered = ColdRoot::Fork(ForkRoot {
            filtered: Some(FilteredFork {
                owner: Uuid::from_u128(3), digest: [6; 32], position: 5, time: Timestamp(5),
                filter_digest: [5; 32], sealed_filter: Bytes::from_static(b"ciphertext"), parent_root: root.encode().unwrap(),
            }),
            ..fork.clone()
        });
        assert_eq!(filtered.depth(), 0);
        assert_eq!(cold_root_time(&filtered.encode().unwrap()).unwrap(), Some(5));
        let ColdRoot::Fork(mut projected) = filtered.clone() else { unreachable!() };
        let empty = |fork: &ForkRoot| fork.filtered.as_ref().unwrap().sealed_filter.is_empty();
        let succeeded = projected.clone().after_loss(Uuid::from_u128(3));
        assert!(empty(&succeeded), "a loss successor keeps no ciphertext under a key of the lost database");
        let encoded = ColdRoot::Fork(succeeded.clone()).encode().unwrap();
        assert_eq!(ColdRoot::decode(&encoded).unwrap(), ColdRoot::Fork(succeeded.clone()));
        assert_eq!(cold_root_time(&encoded).unwrap(), Some(5));
        let bare = ColdRoot::Fork(ForkRoot { cut: projected.cut, ..succeeded });
        assert!(bare.encode().is_err() || ColdRoot::decode(&bare.encode().unwrap()).is_err(), "a child needs its filter");
        projected.cut = projected.loss_cut(Uuid::from_u128(3));
        for (position, time) in [(5, 6), (4, 5), (5, 5)] {
            projected.cut = ForkCut::Exact { position, time: Timestamp(time), cap: Some(Timestamp(6)), valid_time: None };
            let cold = ColdRoot::Fork(projected.clone());
            if (position, time) == (5, 5) {
                let encoded = cold.encode().unwrap();
                assert_eq!(ColdRoot::decode(&encoded).unwrap(), cold);
                let digest = projected.filtered.as_ref().unwrap().digest;
                let start = encoded.windows(digest.len()).position(|bytes| bytes == digest).unwrap() + digest.len();
                for offset in [start, start + 8] {
                    let mut shifted = encoded.to_vec();
                    shifted[offset..offset + 8].copy_from_slice(&6u64.to_be_bytes());
                    assert!(ColdRoot::decode(&shifted).is_err());
                }
            } else {
                assert!(cold.encode().is_err());
            }
        }
        for cold in [ColdRoot::Empty { window: DAY, terms: terms(), lost: None, lineage_policy: LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None },
            ColdRoot::Empty { window: DAY, terms: terms(), lost: None, lineage_policy: LineagePolicy::Immutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None }, empty_loss, root, ColdRoot::Fork(fork), as_of, bitemporal, loss, filtered] {
            assert_eq!(ColdRoot::decode(&cold.encode().unwrap()).unwrap(), cold);
        }
    }

    #[test]
    fn the_fixed_parts_of_a_root_have_these_bytes() {
        let word = |n: u64| n.to_be_bytes();
        let position = image(&stored::Position { through: 0x0102, last_masking: u64::MAX, depth: 0x0304_0506 });
        assert_eq!(position, [&word(0x0102)[..], &[0xff; 8], &[3, 4, 5, 6]].concat());
        assert!((0..20).all(|end| stored::Position::restore(&position[..end]).is_err()));

        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(8), root: [1; 32],
            cut: ForkCut::Exact { position: 4, time: Timestamp(-5), cap: Some(Timestamp(6)), valid_time: None },
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None,
            shared: Some(CappedFork { owner: Uuid::from_u128(3), digest: [3; 32], time: Timestamp(-5) }),
            owed: Vec::new(), custody_edep: None, witnessed_floor: None,
        };
        let head = [
            &[FORMAT, FORK][..], &word(crate::sections::FOLD_ENCODER), &2u128.to_be_bytes(), &word(7), &word(8), &[1; 32], &[0, 0, 0, 4],
            &word(window_micros(DAY).unwrap()), &word(42), &[0x5a; 32], &[0x5c; 32],
        ].concat();
        let image_of = [&[2][..], &3u128.to_be_bytes(), &[3; 32], &(-5i64).to_be_bytes()].concat();
        let exact = [&word(4)[..], &(-5i64).to_be_bytes(), &[1], &word(6)].concat();
        for (cut, tail) in [
            (fork.cut, [&[3][..], &exact, &image_of].concat()),
            (ForkCut::DeclaredLoss { lost: Uuid::from_u128(9), inherited: None }, [&[2][..], &9u128.to_be_bytes(), &[0]].concat()),
        ] {
            let shared = fork.shared.clone().filter(|_| cut == fork.cut);
            let root = ColdRoot::Fork(ForkRoot { cut, shared, ..fork.clone() });
            assert_eq!(root.encode().unwrap(), [&head[..], &tail].concat());
        }
    }

    #[test]
    fn every_birth_root_carries_a_statement_and_a_root_without_one_is_refused() {
        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head,
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None,
            owed: Vec::new(), custody_edep: None, witnessed_floor: None,
        };
        let empty = ColdImage::empty(DAY, terms()).unwrap().decode().unwrap();
        for root in [empty, ColdRoot::Fork(fork), ColdRoot::Imported(imported())] {
            assert_eq!(root.terms(), Some(terms()));
            let mut encoded = root.encode().unwrap().to_vec();
            let start = encoded.windows(32).position(|bytes| bytes == terms().statement.bytes()).unwrap();
            encoded[start..start + 32].fill(0);
            assert_eq!(ColdRoot::decode(&encoded).unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    #[test]
    fn a_fork_root_states_a_version_at_or_above_its_log_position_and_the_cut_it_reads() {
        let fork = |frontier, position| ColdRoot::Fork(ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(frontier), root: [1; 32],
            cut: ForkCut::Exact { position, time: Timestamp(5), cap: None, valid_time: None },
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None,
            owed: Vec::new(), custody_edep: None, witnessed_floor: None,
        });
        for (frontier, position) in [(7, 7), (47, 8), (47, 47)] {
            let root = fork(frontier, position);
            assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
        }
        for (frontier, position) in [(6, 6), (7, 8), (47, 48)] {
            assert_eq!(fork(frontier, position).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    #[test]
    fn a_genesis_cap_uses_only_the_recorded_time_even_after_loss() {
        let asked = Timestamp(6);
        for (time, signed) in [(Timestamp::MIN, None), (Timestamp(0), Some(Timestamp(0))), (Timestamp(5), Some(Timestamp(5)))] {
            let mut fork = ForkRoot {
                parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32],
                cut: ForkCut::Exact { position: 4, time, cap: Some(asked), valid_time: Some(Timestamp(77)) },
                depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
            };
            assert_eq!(fork.genesis_cap_time(), signed);
            fork.cut = fork.loss_cut(Uuid::from_u128(9));
            assert_eq!(fork.genesis_cap_time(), signed);
            assert_eq!(fork.as_of(), Some(asked));
            let encoded = ColdRoot::Fork(fork).encode().unwrap();
            assert_eq!(cold_root_time(&encoded).unwrap(), signed.map(|time| time.0));
        }
    }

    #[test]
    fn exact_loss_roots_require_a_complete_selection_and_the_original_parent_catalog() {
        let lost = Uuid::from_u128(9);
        let mut fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head,
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
        };
        for (cap, valid_time) in [(None, None), (Some(Timestamp(6)), None), (None, Some(Timestamp(0))), (Some(Timestamp(6)), Some(Timestamp(-1)))] {
            fork.cut = ForkCut::Exact { position: 4, time: Timestamp(5), cap, valid_time };
            let loss = ColdRoot::Fork(ForkRoot { cut: fork.loss_cut(lost), ..fork.clone() });
            let encoded = loss.encode().unwrap();
            assert_eq!(ColdRoot::decode(&encoded).unwrap(), loss);
            assert_eq!(loss.lost(), Some(lost));
            for len in 0..encoded.len() {
                assert!(ColdRoot::decode(&encoded[..len]).is_err());
            }
        }
        let direct = ColdRoot::Fork(ForkRoot { cut: fork.loss_cut(fork.parent), ..fork });
        assert!(direct.encode().is_err());
    }

    #[test]
    fn scalar_birth_root_preserves_zero_and_refuses_the_retired_tag() {

        let plain = ColdImage::empty(DAY, terms()).unwrap();
        assert_eq!(plain.clone().with_birth_custody_edep(None).unwrap(), plain);
        let stamp = 0;
        let bytes = plain.root.clone();
        let birth = plain.with_birth_custody_edep(Some(stamp)).unwrap();
        assert_eq!(birth.root.as_ref(), [&[FORMAT, STAMPED_BIRTH], &0u64.to_be_bytes()[..], bytes.as_ref()].concat());
        assert!(ColdRoot::decode(&[FORMAT, 3, 0, 0, 0, 0]).is_err());
        let decoded = birth.decode().unwrap();
        assert!(matches!(&decoded, ColdRoot::Empty { custody_edep: Some(cover), .. } if cover == &stamp));
        assert_eq!(decoded.encode().unwrap(), birth.root);
    }

    #[test]
    fn cold_root_time_decodes_root_time_and_propagates_decode_errors() {
        let root = ColdRoot::Root(RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 3, owed: Vec::new() });
        assert_eq!(cold_root_time(&root.encode().unwrap()).unwrap(), Some(17));
        let empty = ColdRoot::Empty { window: DAY, terms: terms(), lost: None, lineage_policy: LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None };
        assert_eq!(cold_root_time(&empty.encode().unwrap()).unwrap(), None);
        assert!(cold_root_time(&[0, 1, 2]).is_err());
    }

    #[test]
    fn earlier_cold_root_formats_are_refused() {
        for format in [8, 9, 10, 12, 13] {
            assert_eq!(ColdRoot::decode(&[format, FORK]).unwrap_err().code.name, "rtdb/root-format");
        }
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_fork_birth_time() {
        assert_eq!(ColdRoot::decode(&[17, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_an_exact_fork_census() {
        assert_eq!(ColdRoot::decode(&[16, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_capped_shared_census() {
        assert_eq!(ColdRoot::decode(&[15, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_birth_census_register() {
        assert_eq!(ColdRoot::decode(&[14, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_from_before_named_catalogs_birth_digests_and_positions_from_zero_is_refused() {
        assert_eq!(FORMAT, 24);
        for kind in [EMPTY, ROOT, FORK, STAMPED_BIRTH, IMPORTED, OWING, WITNESSED_FLOOR] {
            for old in [21, 22, 23] {
                assert_eq!(ColdRoot::decode(&[old, kind]).unwrap_err().code, crate::errors::ROOT_FORMAT);
            }
        }
    }

    #[tokio::test]
    async fn a_birth_object_without_a_digest_is_refused_by_its_format() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        let mut old = ColdImage::empty(DAY, terms()).unwrap().object().encode().unwrap().to_vec();
        old[0] = 1;
        birth_object_path(db).unwrap().write(store.as_ref(), old.into()).await.unwrap();
        assert_eq!(birth_object(store.as_ref(), db).await.unwrap_err().code, crate::errors::ROOT_FORMAT);
        assert_eq!(newest_object(store.as_ref(), db).await.unwrap_err().code, crate::errors::ROOT_FORMAT);
    }

    /// A fork that owns its files or an import can have lost its birth object. Only the old names then say it has roots.
    #[tokio::test]
    async fn a_listed_root_of_an_unknown_name_is_refused_and_not_passed_over() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        let name = format!("{:020}/{:020}/{}", 9, 1, "ab".repeat(32));
        Passthrough::misnamed_root(db, &name).unwrap().write(store.as_ref(), Bytes::from_static(b"old")).await.unwrap();
        let refused = |error: Anomaly| assert_eq!(error.code, crate::errors::ROOT_FORMAT);
        refused(newest_object(store.as_ref(), db).await.unwrap_err());
        refused(newest_object_through(store.as_ref(), db, Some(Lsn(3))).await.unwrap_err());
        refused(object_keys_at(store.as_ref(), db, Lsn(9)).await.unwrap_err());
        refused(object_at(store.as_ref(), db, Lsn(9), RootNamed::Object([9; 32])).await.unwrap_err());
        refused(root_images(store.as_ref(), db).await.unwrap_err());
        refused(newest_checkpoint(store.as_ref(), db).await.unwrap_err());
        assert!(newest_object(store.as_ref(), Uuid::from_u128(2)).await.unwrap().is_none(), "another database has no such name");
    }

    const DAY: Duration = Duration::from_secs(86_400);

    #[test]
    fn a_birth_window_of_zero_or_past_the_bound_is_refused_before_any_bytes() {
        assert_eq!(ColdImage::empty(Duration::ZERO, terms()).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(MAX_HISTORY_WINDOW + Duration::from_micros(1), terms()).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(DAY, terms()).unwrap().birth_window().unwrap(), Some(DAY));
    }

    #[test]
    fn a_cold_root_with_the_retired_history_label_is_refused() {
        assert_eq!(ColdRoot::decode(&[18, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_birth_root_naming_no_fold_encoder_is_refused() {
        for kind in [EMPTY, FORK] {
            assert_eq!(ColdRoot::decode(&[19, kind]).unwrap_err().code, crate::errors::ROOT_FORMAT);
            assert_eq!(ColdRoot::decode(&[FORMAT, kind, 0, 0]).unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    /// A build with another fold encoder reads no base this one wrote, so it folds no record above one.
    #[test]
    fn a_root_of_another_fold_encoder_is_refused_in_every_kind() {
        use crate::sections::FOLD_ENCODER;
        use prost::Message;
        let root = ColdRoot::Root(RootRef {
            history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
        });
        let publication = crate::sections::RootPublish(root_publish(9));
        let body = root.encode().unwrap();
        let own = publication.encode().unwrap();
        assert!(body.ends_with(&own));
        let foreign = crate::proto::RootPublish { codec: Some(FOLD_ENCODER + 1), ..publication.to_proto().unwrap() }.encode_to_vec();
        let foreign_root = [&body[..body.len() - own.len()], &foreign[..]].concat();
        assert_eq!(ColdRoot::decode(&foreign_root).unwrap_err().code, crate::errors::FOLD_ENCODER);

        let empty = ColdImage::empty(DAY, terms()).unwrap();
        let stamped = empty.clone().with_birth_custody_edep(Some(0)).unwrap();
        for (birth, prefix) in [(empty, 2), (stamped, 12)] {
            let mut bytes = birth.root.to_vec();
            assert_eq!(bytes[prefix..prefix + 8], FOLD_ENCODER.to_be_bytes());
            bytes[prefix..prefix + 8].copy_from_slice(&(FOLD_ENCODER + 1).to_be_bytes());
            assert_eq!(ColdRoot::decode(&bytes).unwrap_err().code, crate::errors::FOLD_ENCODER);
        }
        let fork = [&[FORMAT, FORK][..], &(FOLD_ENCODER + 1).to_be_bytes()[..]].concat();
        assert_eq!(ColdRoot::decode(&fork).unwrap_err().code, crate::errors::FOLD_ENCODER);
    }

    /// Encoder 7 kept its fork list, archive index and staged payload custody in forms that this build does not read.
    #[tokio::test]
    async fn a_database_whose_side_records_have_the_earlier_form_is_refused_at_its_opening() {
        let (store, db) = (rtdb_unit_store::memory::units(), Uuid::from_u128(1));
        let ColdImage { root, basis, .. } = ColdImage::empty(DAY, terms()).unwrap();
        let mut root = root.to_vec();
        root[2..10].copy_from_slice(&7_u64.to_be_bytes());
        let stored = RootObject { root: root.into(), basis }.encode_birth(db).unwrap();
        birth_object_path(db).unwrap().write(&store, stored).await.unwrap();
        let (older, refused) = newest_replay_base(&store, db, None).await.unwrap().or_older();
        assert!(older.is_none());
        let refused = refused.unwrap();
        assert_eq!(refused.code, crate::errors::FOLD_ENCODER);
        assert!(refused.message.as_deref().unwrap().contains("start a new database"), "{refused}");
    }

    #[test]
    fn a_root_in_format_four_is_refused() {
        assert_eq!(ColdRoot::decode(&[4, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_three_is_refused() {
        assert_eq!(ColdRoot::decode(&[3, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_two_is_refused() {
        assert_eq!(ColdRoot::decode(&[2, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_one_is_refused() {
        assert_eq!(ColdRoot::decode(&[1, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn root_names_sort_as_their_positions_then_their_publishers() {
        let db = Uuid::from_u128(1);
        let (nine, ten) = (root_key(db, Lsn(9), 7, [6; 32], b"root").unwrap(), root_key(db, Lsn(10), 3, [6; 32], b"root").unwrap());
        assert!(nine.as_str() < ten.as_str());
        assert!(root_key(db, Lsn(10), 3, [6; 32], b"root").unwrap().as_str() < root_key(db, Lsn(10), 4, [6; 32], b"root").unwrap().as_str());
        assert_eq!(root_key_position(db, &ten), Some(Lsn(10)));
        let last = root_key(db, Lsn(10), u64::MAX, [6; 32], b"root").unwrap();
        assert_eq!(root_key_position(db, &last), Some(Lsn(10)));
        let overflow = ObjectKey::new(last.as_str().replace("18446744073709551615", "18446744073709551616")).unwrap();
        assert_eq!(root_key_position(db, &overflow), None);
        assert_ne!(ten, root_key(db, Lsn(10), 3, [6; 32], b"other").unwrap());
        assert_eq!(root_key_identity(db, &ten), Some((10, [6; 32])), "the register's name for the root, without a read");
        assert_eq!(root_key_identity(db, birth_object_path(db).unwrap().key()), None);
        let old = ObjectKey::new(publication_prefix(&ten)).unwrap();
        assert_eq!(root_key_position(db, &old), None);
        for malformed in [ten.as_str().rsplit_once('-').unwrap().0.to_owned(), ten.as_str().replace("06", "0G"), ten.as_str().replace("06", "0A"), format!("{ten}0")] {
            assert_eq!(root_key_position(db, &ObjectKey::new(malformed).unwrap()), None);
        }
        assert_eq!(root_key_position(db, birth_object_path(db).unwrap().key()), Some(Lsn(0)));
        let birth = birth_object_path(db).unwrap();
        assert!(birth.key().as_str() < nine.as_str());
        let elsewhere = ObjectKey::new(birth.key().as_str().replacen(&format!("{:020}", 0), &format!("{:020}", 1), 1)).unwrap();
        assert_ne!(&elsewhere, birth.key());
        assert_eq!(root_key_position(db, &elsewhere), None, "a birth root lies at position zero");
        assert_eq!(root_key_position(Uuid::from_u128(2), &ten), None, "another database's root names no position here");
        assert_eq!(root_key_position(db, &roots_prefix_key(db).unwrap()), None);
    }

    #[tokio::test]
    async fn two_publishers_roots_at_one_position_coexist_and_each_is_found_by_its_digest() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        let mut images = Vec::new();
        for last_masking in [Lsn(0), Lsn(3)] {
            let root = RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking, depth: 0, owed: Vec::new() };
            images.push(births::certified_image(db, root).await);
        }
        for (publisher, image) in [5, 6].into_iter().zip(&images) {
            let bytes = image.object().encode().unwrap();
            root_object(db, image.through, publisher, image.catalog().unwrap(), &bytes).unwrap().write(store.as_ref(), bytes).await.unwrap();
        }
        for image in &images {
            let found = object_at(store.as_ref(), db, Lsn(10), RootNamed::Object(root_digest(&image.root))).await.unwrap();
            assert_eq!(found.root, image.root);
        }
        assert_eq!(object_keys_at(store.as_ref(), db, Lsn(10)).await.unwrap(), vec![
            root_key(db, Lsn(10), 6, images[1].catalog().unwrap(), &images[1].object().encode().unwrap()).unwrap(),
            root_key(db, Lsn(10), 5, images[0].catalog().unwrap(), &images[0].object().encode().unwrap()).unwrap(),
        ]);
        assert_eq!(newest_object(store.as_ref(), db).await.unwrap().unwrap().root, images[1].root, "the newest publisher's root at the newest position");
        assert!(object_at(store.as_ref(), db, Lsn(10), RootNamed::Object([9; 32])).await.unwrap_err()
            .is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
    }

    #[tokio::test]
    async fn the_newest_root_is_the_last_one_listed() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        for through in [9, 10, 100] {
            let root = RootRef { history: Default::default(), root_publish: root_publish(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0, owed: Vec::new() };
            let image = births::certified_image(db, root).await;
            let bytes = image.object().encode().unwrap();
            root_object(db, image.through, through, image.catalog().unwrap(), &bytes).unwrap().write(store.as_ref(), bytes).await.unwrap();
        }
        assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
    }

    pub(crate) mod births {
        use std::sync::Arc;
        use std::time::Duration;

        use bytes::Bytes;
        use logkeeper_contract::{Birth, Head, HeadVersion, Lsn, Next, NodeId, Record, SealEnvelope, Sealed, Versioned, Writer as LogWriter};
        use logkeeper_testkit::MemoryLog;
        use rtdb_domain::placement::{DbRef, Scope};
        use rtdb_log::{CellLimits, DatabaseLog, PoolLog, log_address, memory::named};
        use rtdb_unit_store::memory::MemoryUnits;
        use uuid::Uuid;

        use super::*;

        async fn wake_as(log: &DatabaseLog, expected: HeadVersion) -> (Versioned<Head>, Box<dyn LogWriter>) {
            match log.heads().seal(SealEnvelope::new(&log.log_ref(), expected, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() {
                Sealed::Hot { head, writer } => (head, writer),
                Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
            }
        }

        fn scope() -> Scope { named("test", "pool") }

        pub(crate) fn db_ref(db: Uuid) -> DbRef {
            let Scope { cell, pool } = scope();
            DbRef { cell, pool, db }
        }

        pub(crate) fn empty() -> ColdImage {
            ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap()
        }

        fn new_log(db: Uuid) -> DatabaseLog {
            let world = MemoryLog::world(Duration::from_millis(50));
            let verifier = world.lock().unwrap().identities();
            let scope = scope();
            let handle = Arc::new(MemoryLog::handle(
                &world, [1; 32], NodeId(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool),
            ));
            let keys = world.lock().unwrap().segment_keys();
            PoolLog::over(rtdb_effects::system::monotonic(), handle, keys, verifier, CellLimits::TEST_DEFAULT, scope).database(db)
        }

        async fn create(log: &DatabaseLog, birth: &ColdImage) -> Versioned<Head> {
            log.heads().birth(&log.db, Birth::empty(log.log_ref().log, root_digest(&birth.root))).await.unwrap()
        }

        /// A database whose store holds its root at `through`, on the checkpoint of its writer.
        pub(crate) async fn stored_root(through: u64) -> (DbRef, Arc<UnitStore>, ColdImage) {
            let (_, db, store, image) = retirable_root(through).await;
            (db, store, image)
        }

        /// [`stored_root`], with the units that can lose the object again.
        pub(crate) async fn retirable_root(through: u64) -> (MemoryUnits, DbRef, Arc<UnitStore>, ColdImage) {
            let (units, db) = (MemoryUnits::new(), Uuid::from_u128(1));
            let (store, _, writer) = records_in(&units, db, through).await;
            let root = root_at(through, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(&store, db, 1, &root, checkpoint.clone()).await.unwrap();
            let image = ColdImage::of(&ColdRoot::Root(root), RootBasis::Checkpoint(Box::new(checkpoint))).unwrap();
            (units, db_ref(db), store, image)
        }

        #[tokio::test]
        async fn offset_head_and_loss_births_record_the_checkpoint_version() {
            use crate::durable_roots::{ColdRoot, ForkCut, ForkRoot, RootBasis, RootRef, publication, put_birth_root};
            use rtdb_lineage::lineage;
            use rtdb_reclaim_ledger::collection::CollectionRecords;
            use rtdb_value::{coord::Version, timestamp::Timestamp};

            let [parent, child, successor] = [1, 2, 3].map(Uuid::from_u128);
            let log = new_log(parent);
            let store = rtdb_unit_store::memory::writer();
            let window = crate::meta::DEFAULT_HISTORY_WINDOW;
            let empty = ColdImage::empty(window, terms()).unwrap();
            put_birth_root(store.as_ref(), parent, &empty, None).await.unwrap();
            let created = create(&log, &empty).await;
            let (_, writer) = wake_as(&log, created.version).await;
            let physical = Lsn(7);
            let version = Version(47);
            writer.send(Lsn(1), (0..physical.0).map(|_| Record::new(Bytes::from_static(b"record"), [0; 32])).collect())
                .unwrap().await.unwrap();
            let published = rtdb_catalog::publish::RootPublish {
                frontier: version, through: rtdb_value::coord::Lsn(physical.0), root: [3; 32],
                chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
                reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            };
            let root = RootRef { history: Default::default(), root_publish: published, through: physical, last_masking: Lsn(0), depth: 0, owed: Vec::new() };
            let bytes = ColdRoot::Root(root.clone()).encode().unwrap();
            let checkpoint = writer.checkpoint(physical, logkeeper_contract::root_digest(&bytes)).unwrap();
            publication::put_unstaged_root(store.as_ref(), parent, 1, &root, checkpoint.clone()).await.unwrap();
            CollectionRecords::new(store.as_ref()).wake_checkpoint(parent, AppendAuthority::fixture(1), (physical.0, [3; 32]), &checkpoint).await.unwrap().unwrap();
            let registered = crate::durable_roots::retained::RegisteredRetainedRoot::require(
                store.as_ref(), parent, physical, [3; 32],
            ).await.unwrap();
            let mut wrong = checkpoint.clone();
            wrong.opaque_root_digest = [4; 32];
            assert!(registered.open_checkpoint_basis(store.as_ref(), &wrong).await.unwrap_err()
                .is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
            let fork = ForkRoot {
                parent, at: physical.0, frontier: version, root: [3; 32], cut: ForkCut::Head,
                depth: 1, window, birth_time: Timestamp(120), terms: terms(), filtered: None, shared: None,
                owed: Vec::new(), custody_edep: None, witnessed_floor: None,
            };
            let basis = RootBasis::Fork { parent: Box::new(checkpoint) };
            for named in [physical.0, version.0 - 1, version.0 + 1] {
                let wrong = ColdImage::of(&ColdRoot::Fork(ForkRoot { frontier: Version(named), ..fork.clone() }), basis.clone()).unwrap();
                assert_eq!(put_birth_root(store.as_ref(), child, &wrong, None).await.unwrap_err().code, crate::errors::ROOT_MALFORMED,
                    "the root covers version {version:?}, not {named}");
            }
            let head = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
            assert_eq!((head.through, head.last_masking), (Lsn(0), Lsn(0)), "the log of a child is its own");
            assert_eq!(head.cut(), SealedCut::empty(root_digest(&head.root)));
            let first = fork.birth_address().unwrap();
            assert_eq!(first, fork.line().unwrap().address(Lsn(1)).unwrap());
            assert_eq!(first.version, Version(version.0 + 1), "the first version of the child is above every version that it inherits");
            assert_eq!(fork.catalog_at(), rtdb_value::coord::Lsn(physical.0), "the catalog it reads is still the parent's");
            put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
            assert_eq!(lineage::child_birth(store.as_ref(), parent, child).await.unwrap(),
                lineage::ChildBirth::Forked { at: version.0, as_of: None });
            let loss = ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: parent, inherited: None }, ..fork }), basis).unwrap();
            put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
            assert_eq!(lineage::lineage(store.as_ref(), successor).await.unwrap().born_of.unwrap().source_through, version.0);

            CollectionRecords::new(store.as_ref()).write_root_register(parent, 1, [(8, [4; 32])], None).await.unwrap();
            put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
            put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
            let fresh = Uuid::from_u128(4);
            assert_eq!(put_birth_root(store.as_ref(), fresh, &head, None).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        }

        async fn seven_records(db: Uuid) -> (Arc<UnitStore>, DatabaseLog, Box<dyn LogWriter>) {
            records(db, 7).await
        }

        pub(crate) async fn certified_image(db: Uuid, root: RootRef) -> ColdImage {
            let (_, _, writer) = records(db, root.through.0).await;
            let bytes = ColdRoot::Root(root.clone()).encode().unwrap();
            let cp = writer.checkpoint(root.through, root_digest(&bytes)).unwrap();
            ColdImage::of(&ColdRoot::Root(root), RootBasis::Checkpoint(Box::new(cp))).unwrap()
        }

        async fn records(db: Uuid, count: u64) -> (Arc<UnitStore>, DatabaseLog, Box<dyn LogWriter>) {
            records_in(&MemoryUnits::new(), db, count).await
        }

        /// A log of `count` records, each a batch of its own, since a checkpoint names only the end of a batch.
        async fn records_in(units: &MemoryUnits, db: Uuid, count: u64) -> (Arc<UnitStore>, DatabaseLog, Box<dyn LogWriter>) {
            let log = new_log(db);
            let store = Arc::clone(units.writer());
            let empty = empty();
            crate::durable_roots::put_birth_root(store.as_ref(), db, &empty, None).await.unwrap();
            let created = create(&log, &empty).await;
            let (_, writer) = wake_as(&log, created.version).await;
            for at in 1..=count {
                writer.send(Lsn(at), vec![Record::new(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();
            }
            (store, log, writer)
        }

        /// A root of `db`'s own at `through` over the catalog `digest`.
        fn root_at(through: u64, digest: u8) -> RootRef {
            RootRef {
                history: Default::default(),
                root_publish: rtdb_catalog::publish::RootPublish {
                    frontier: rtdb_value::coord::Version(through), through: rtdb_value::coord::Lsn(through), root: [digest; 32],
                    chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
                    reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
                },
                through: Lsn(through), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
            }
        }

        fn certified(writer: &dyn LogWriter, root: &RootRef) -> Checkpoint {
            let bytes = ColdRoot::Root(root.clone()).encode().unwrap();
            writer.checkpoint(root.through, logkeeper_contract::root_digest(&bytes)).unwrap()
        }

        /// The ledger's evidence for an object under `checkpoint`. Its bytes play no part in the register's decision.
        async fn parked_object(
            records: &rtdb_reclaim_ledger::collection::CollectionRecords<'_>, db: Uuid, epoch: u64, checkpoint: &Checkpoint,
        ) -> rtdb_reclaim_ledger::collection::ParkedObject {
            let bytes = Bytes::from(checkpoint.opaque_root_digest.to_vec());
            let object = root_object(db, checkpoint.through, epoch, [0; 32], &bytes).unwrap();
            records.store_parked(db, epoch, checkpoint, &object, bytes).await.unwrap()
        }

        /// A trim may rest on a register entry as soon as it lands, so the object comes first.
        #[tokio::test]
        async fn a_sealed_head_registers_after_its_object_and_only_at_its_admitted_cut() {
            use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_REGISTRY};

            let db = Uuid::from_u128(1);
            let (store, _, writer) = seven_records(db).await;
            let records = CollectionRecords::new(&store);
            let root = root_at(7, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            let registered = (7, root.root_publish.root);
            let authority = AppendAuthority::fixture(1);

            let other = certified(writer.as_ref(), &root_at(7, 4));
            let cases = [
                (1, 6, parked_object(&records, db, 1, &checkpoint).await, "admitted at another cut"),
                (2, 7, parked_object(&records, db, 1, &checkpoint).await, "admitted for the next writer"),
                (1, 7, parked_object(&records, db, 1, &other).await, "the object of another root"),
                (1, 7, parked_object(&records, db, 2, &checkpoint).await, "an object claimed for another epoch"),
                (1, 7, parked_object(&records, Uuid::from_u128(2), 1, &checkpoint).await, "an object of another database"),
            ];
            for (epoch, at, stored, why) in cases {
                let admission = records.admit_park(db, AppendAuthority::fixture(epoch), at).await.unwrap();
                let refused = records.park_checkpoint(db, authority, registered, &checkpoint, admission, stored).await.unwrap_err();
                assert_eq!(refused.code, ROOT_REGISTRY, "{why}");
                assert!(records.read_root_register(db).await.unwrap().is_none(), "{why}");
            }

            let admission = records.admit_park(db, authority, 7).await.unwrap();
            let stored = parked_object(&records, db, 1, &checkpoint).await;
            records.park_checkpoint(db, authority, registered, &checkpoint, admission, stored).await.unwrap();
            assert!(records.read_root_register(db).await.unwrap().unwrap().selects_seal(&checkpoint));
        }

        #[tokio::test]
        async fn unbound_checkpoints_leave_the_staged_root_unpublished() {
            use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_REGISTRY, root_history::RootHistory};

            let db = Uuid::from_u128(1);
            let (store, _, writer) = seven_records(db).await;
            let records = CollectionRecords::new(&store);
            let root = root_at(7, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            let registered = (7, root.root_publish.root);
            assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(1), registered).await.unwrap().map(|staged| staged.root()), Some(registered));
            let staged = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(staged.pending(), &[registered]);
            assert!(staged.publication(registered).is_none());
            let mut history = RootHistory::default();
            for bad in [
                Checkpoint { opaque_root_digest: logkeeper_contract::NO_ROOT, ..checkpoint.clone() },
                Checkpoint { through: Lsn(8), ..checkpoint.clone() },
                {
                    let mut other = checkpoint.clone();
                    other.log_ref.log.0 = 2;
                    other
                },
            ] {
                assert_eq!(records.cover_boundary(db, AppendAuthority::fixture(1), registered, &bad).await.unwrap_err().code, ROOT_REGISTRY);
                assert_eq!(records.wake_checkpoint(db, AppendAuthority::fixture(2), registered, &bad).await.unwrap_err().code, ROOT_REGISTRY);
                let admission = records.admit_park(db, AppendAuthority::fixture(2), registered.0).await.unwrap();
                let stored = parked_object(&records, db, 2, &bad).await;
                assert_eq!(records.park_checkpoint(db, AppendAuthority::fixture(2), registered, &bad, admission, stored).await.unwrap_err().code, ROOT_REGISTRY);
                assert_eq!(records.read_root_register(db).await.unwrap().unwrap(), staged);
                assert_eq!(history.observe_seal(db, registered, &bad).unwrap_err().code, ROOT_REGISTRY);
                assert_eq!(history, RootHistory::default());
            }
            publication::put_unstaged_root(&store, db, 1, &root, checkpoint.clone()).await.unwrap();
            for _ in 0..2 {
                assert_eq!(records.cover_boundary(db, AppendAuthority::fixture(1), registered, &checkpoint).await.unwrap(), Some(registered));
                history.observe_seal(db, registered, &checkpoint).unwrap();
            }
            let landed = records.read_root_register(db).await.unwrap().unwrap();
            assert!(landed.pending().is_empty());
            assert!(landed.published_image(registered, &checkpoint.opaque_root_digest).is_some());
            assert!(history.covers(registered));
        }

        #[tokio::test]
        async fn a_losing_boundary_upload_stays_protected_without_authorizing_birth() {
            use rtdb_reclaim_ledger::collection::CollectionRecords;
            use crate::durable_roots::retained::RegisteredRetainedRoot;

            let [db, child] = [1, 2].map(Uuid::from_u128);
            let (store, _, writer) = seven_records(db).await;
            let records = CollectionRecords::new(&store);
            for digest in [3, 4] {
                let root = root_at(7, digest);
                records.stage_boundary(db, AppendAuthority::fixture(1), (7, root.root_publish.root)).await.unwrap().unwrap();
                publication::put_unstaged_root(&store, db, 1, &root, certified(writer.as_ref(), &root)).await.unwrap();
            }
            let winner = (7, [3; 32]);
            for digest in [3, 4] {
                assert_eq!(records.cover_boundary(db, AppendAuthority::fixture(1), (7, [digest; 32]), &certified(writer.as_ref(), &root_at(7, digest))).await.unwrap(), Some(winner));
            }
            let held = RegisteredRetainedRoot::require(&store, db, Lsn(7), [4; 32]).await.unwrap();
            let (image, _) = held.image(&store).await.unwrap();
            let RootBasis::Checkpoint(parent) = image.basis else { panic!("owned checkpoint") };
            let fork = ForkRoot {
                parent: db, at: 7, frontier: Version(7), root: [4; 32], cut: ForkCut::Head, depth: 1,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
                filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
            };
            let basis = RootBasis::Fork { parent };
            for cut in [ForkCut::Head, ForkCut::DeclaredLoss { lost: db, inherited: None }] {
                let root = ColdRoot::Fork(ForkRoot { cut, ..fork.clone() });
                let birth = ColdImage::of(&root, basis.clone()).unwrap();
                assert_eq!(put_birth_root(&store, child, &birth, None).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
                assert!(birth_object(&store, child).await.unwrap().is_none());
            }
            assert_eq!(point_of(&store, db).await, Some(winner));
            assert!(records.registered_root(db, 7, [4; 32]).await.unwrap());
        }

        #[tokio::test]
        async fn a_filtered_birth_keeps_exact_parent_evidence_after_collection() {
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let [db, child] = [1, 2].map(Uuid::from_u128);
            let units = MemoryUnits::new();
            let (store, _, writer) = records_in(&units, db, 7).await;
            let root = root_at(7, 3);
            let cp = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(&store, db, 1, &root, cp.clone()).await.unwrap();
            CollectionRecords::new(&store).wake_checkpoint(db, AppendAuthority::fixture(1), (7, [3; 32]), &cp).await.unwrap().unwrap();
            let parent = object_at(&store, db, Lsn(7), RootNamed::Cut(&checkpoint_cut(&cp))).await.unwrap();
            let mut fork = ForkRoot {
                parent: db, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 0,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
                filtered: Some(FilteredFork {
                    owner: child, digest: [6; 32], position: 7, time: Timestamp(113),
                    filter_digest: [5; 32], sealed_filter: Bytes::from_static(b"ciphertext"), parent_root: parent.root.clone(),
                }),
                shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
            };
            let basis = RootBasis::Fork { parent: Box::new(cp.clone()) };
            let birth = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
            put_birth_root(&store, child, &birth, None).await.unwrap();
            let key = root_key(db, Lsn(7), 1, [3; 32], &parent.object().encode().unwrap()).unwrap();
            units.retire(&key).await.unwrap();
            let opened = birth_object(&store, child).await.unwrap().unwrap();
            let ColdRoot::Fork(reopened) = opened.decode().unwrap() else { panic!("a fork") };
            assert_eq!(reopened.checkpoint_image(&cp).unwrap(), Some(parent));
            let mut twin = root;
            twin.root_publish.writer_history_floor = 1;
            fork.filtered.as_mut().unwrap().parent_root = ColdRoot::Root(twin).encode().unwrap();
            assert!(ColdImage::of(&ColdRoot::Fork(fork), basis).is_err());
        }

        #[tokio::test]
        async fn a_birth_cannot_take_debt_from_a_different_checkpoint_of_the_same_catalog() {
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let [db, child] = [1, 2].map(Uuid::from_u128);
            let (store, _, writer) = seven_records(db).await;
            let mut first = root_at(7, 3);
            first.owed = vec![owed(3, 1, 9)];
            let request = certified(writer.as_ref(), &first);
            publication::put_unstaged_root(&store, db, 1, &first, request.clone()).await.unwrap();
            let later = root_at(7, 3);
            publication::put_unstaged_root(&store, db, 2, &later, certified(writer.as_ref(), &later)).await.unwrap();
            // The log published the catalog, so the register names neither of its two images.
            let published = (7, [3; 32]);
            let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
            history.publish(8, published).unwrap();
            history.cover(9, 8, published).unwrap();
            CollectionRecords::new(&store).register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&history, Some(published), None, &Default::default())).await.unwrap();
            let mut fork = ForkRoot {
                parent: db, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
                filtered: None, shared: None, owed: later.owed, custody_edep: None, witnessed_floor: None,
            };
            let basis = RootBasis::Fork { parent: Box::new(request) };
            let wrong = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
            assert!(put_birth_root(&store, child, &wrong, None).await.is_err());
            assert!(birth_object(&store, child).await.unwrap().is_none());
            fork.owed = first.owed.clone();
            let exact = ColdImage::of(&ColdRoot::Fork(fork), basis).unwrap();
            put_birth_root(&store, child, &exact, None).await.unwrap();
            assert_eq!(birth_object(&store, child).await.unwrap().unwrap().decode().unwrap().owed(), first.owed);
        }

        #[tokio::test]
        async fn fork_selection_survives_a_later_certification_of_the_same_catalog() {
            use crate::durable_roots::retained::RegisteredRetainedRoot;
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let units = MemoryUnits::new();
            let (store, _, writer) = records_in(&units, db, 7).await;
            let root = root_at(7, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(&store, db, 1, &root, checkpoint.clone()).await.unwrap();
            let records = CollectionRecords::new(&store);
            records.stage_boundary(db, AppendAuthority::fixture(1), (7, [3; 32])).await.unwrap().unwrap();
            records.cover_boundary(db, AppendAuthority::fixture(1), (7, [3; 32]), &checkpoint).await.unwrap().unwrap();
            let registered = RegisteredRetainedRoot::require(&store, db, Lsn(7), [3; 32]).await.unwrap();
            let selected = registered.at_checkpoint(&checkpoint).unwrap();
            let mut twin = root.clone();
            twin.root_publish.writer_history_floor = 2;
            publication::put_unstaged_root(&store, db, 2, &twin, certified(writer.as_ref(), &twin)).await.unwrap();
            let (twin_image, retrieved) = registered.image(&store).await.unwrap();
            assert_eq!(retrieved, twin, "protection alone has no installed image constraint");
            let twin_cp = twin_image.basis.own_checkpoint().unwrap();
            let published = RegisteredRetainedRoot::require_published(&store, db, Lsn(7), [3; 32]).await.unwrap();
            let newest = RegisteredRetainedRoot::newest_published(&store, db).await.unwrap().unwrap();
            for winner in [&published, &newest] {
                assert_eq!(winner.image(&store).await.unwrap().1, root);
                assert_eq!(winner.bind(&twin_image).unwrap_err().code, crate::errors::BASIS_RETIRED);
                assert_eq!(winner.at_checkpoint(twin_cp).unwrap_err().code, crate::errors::BASIS_RETIRED);
                assert_eq!(winner.at_checkpoint(&checkpoint).unwrap().image(&store).await.unwrap().1, root);
            }
            let child = Uuid::from_u128(42);
            let overtaken = registered.at_checkpoint(twin_cp).unwrap();
            assert_eq!(overtaken.pin_fork(&store, child, 10).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
            assert!(rtdb_lineage::lineage::edges(&store, db).await.unwrap().is_empty());
            let borrowed = ColdRoot::Fork(ForkRoot {
                parent: db, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
                filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
            });
            let parent_basis = |cp: &Checkpoint| RootBasis::Fork { parent: Box::new(cp.clone()) };
            assert_eq!(require_birth_source(&store, child, &borrowed, &parent_basis(twin_cp)).await.unwrap_err().code,
                crate::errors::BASIS_RETIRED);
            require_birth_source(&store, child, &borrowed, &parent_basis(&checkpoint)).await.unwrap();
            let (_, rechecked) = registered.pin_fork(&store, child, 11).await.unwrap();
            assert_eq!(rechecked.image(&store).await.unwrap().1, root);
            rtdb_lineage::lineage::withdraw_edge(&store, db, child).await.unwrap();
            let (image, restored) = selected.image(&store).await.unwrap();
            assert_eq!(restored, root);
            assert_eq!(durable_point(&store, db).await.unwrap().unwrap(), image);
            let bytes = image.object().encode().unwrap();
            let key = root_key(db, Lsn(7), 1, [3; 32], &bytes).unwrap();
            let other = Uuid::from_u128(2);
            assert_eq!(RootObject::stored(db, &key, &bytes).unwrap(), image);
            assert!(RootObject::stored(db, &root_key(db, Lsn(7), 1, [4; 32], &bytes).unwrap(), &bytes).is_err(), "a name for another catalog");
            let truncated = &bytes[..bytes.len() - 1];
            let short_key = root_key(db, Lsn(7), 1, [3; 32], truncated).unwrap();
            assert!(RootObject::stored(db, &short_key, truncated).is_err());
            let copied = root_key(other, Lsn(7), 1, [3; 32], &bytes).unwrap();
            assert!(RootObject::stored(other, &copied, &bytes).is_err());
            let mut unbacked = image.clone();
            unbacked.basis = RootBasis::Empty;
            let raw = unbacked.object().encode().unwrap();
            let key_without_cp = root_key(db, image.through, 1, [3; 32], &raw).unwrap();
            assert!(RootObject::stored(db, &key_without_cp, &raw).is_err());
            assert!(unbacked.decode().is_err());
            assert!(registered.bind(&unbacked).is_err());
            let empty = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
            assert!(ColdImage { root: empty.root, ..image.clone() }.decode().is_err());
            let mut altered = checkpoint.clone();
            altered.chain[0] ^= 1;
            assert!(registered.at_checkpoint(&altered).unwrap().image(&store).await.is_err());
            let mut changed = checkpoint_cut(&checkpoint);
            changed.chain[0] ^= 1;
            assert!(object_at(&store, db, Lsn(7), RootNamed::Cut(&changed)).await.is_err());
            assert_eq!(object_at(&store, db, Lsn(7), RootNamed::Cut(&checkpoint_cut(&checkpoint))).await.unwrap(), image);
            let mut object = image.object();
            object.basis = RootBasis::Checkpoint(Box::new(altered));
            assert!(RootObject::stored(db, &key, &object.encode().unwrap()).is_err());
            assert_eq!(image.clone().masked_through(Lsn(7)).unwrap().last_masking, Lsn(7), "a head can say more than its root");
            assert!(image.clone().masked_through(Lsn(8)).is_err(), "no masking record lies above the cut");
            assert!(ColdImage::of(&ColdRoot::Root(twin), RootBasis::Checkpoint(Box::new(checkpoint))).is_err());
            units.retire(&key).await.unwrap();
            assert!(selected.image(&store).await.is_err());
            assert!(published.image(&store).await.is_err());
            assert!(newest.image(&store).await.is_err());
            assert!(durable_point(&store, db).await.is_err());
        }

        /// What `durable_point` answers for a database with a checkpoint: its position and catalog.
        async fn point_of(store: &UnitStore, db: Uuid) -> Option<(u64, [u8; 32])> {
            let point = crate::durable_roots::durable_point(store, db).await.unwrap().expect("a birth root was written");
            let checkpoint = point.basis.own_checkpoint()?;
            let ColdRoot::Root(root) = point.decode().unwrap() else { panic!("a checkpoint names a root of the database's own") };
            Some((checkpoint.through.0, root.root_publish.root))
        }

        /// An object that no longer decodes stops a recovery only while the register supplies the root its name gives.
        #[tokio::test]
        async fn a_damaged_object_of_a_released_root_stops_no_recovery() {
            use crate::durable_roots::publication;
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            let base = root_at(4, 3);
            publication::put_unstaged_root(store, db, 1, &base, certified(writer.as_ref(), &base)).await.unwrap();
            let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
            store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
            let records = CollectionRecords::new(store);
            records.write_root_register(db, 1, [(4, [3; 32])], None).await.unwrap();
            let base = newest_replay_base(store, db, None).await.unwrap();
            let found = base.undamaged().expect("a released root is no damage of the database").unwrap();
            assert_eq!((found.through, found.catalog().unwrap()), (Lsn(4), [3; 32]));

            // The register holds the damaged root, first as an upload and then as the newest one that it publishes.
            records.write_root_register(db, 1, [(4, [3; 32])], Some((7, [8; 32]))).await.unwrap();
            let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
            assert!(damage.is_some(), "a supplied root that cannot be read is reported");
            assert_eq!(image.unwrap().through, Lsn(4), "the root below it keeps its files");
            assert!(newest_replay_base(store, db, None).await.unwrap().undamaged().is_err(), "the older root is not the whole of what is stored");
            records.write_root_register(db, 1, [(4, [3; 32]), (7, [8; 32])], None).await.unwrap();
            assert_eq!(newest_replay_base(store, db, None).await.unwrap().or_older().0.unwrap().through, Lsn(4));

            // Once the register lets the older root go, its files can be gone. The empty birth root names no file, so it answers,
            // and the walk of the log above it finds a missing record.
            records.write_root_register(db, 1, [(7, [8; 32])], None).await.unwrap();
            let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
            assert!(damage.is_some());
            assert!(matches!(image.unwrap().decode().unwrap(), ColdRoot::Empty { .. }));
            assert!(newest_replay_base(store, db, None).await.unwrap().undamaged().is_err(), "a damaged root is never read as absent");
        }

        #[tokio::test]
        async fn newest_replay_base_skips_losing_and_ambiguous_pending_rivals_at_same_cut() {
            use crate::durable_roots::publication;
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            let base = root_at(4, 3);
            let winner = root_at(7, 5);
            let loser = root_at(7, 9);
            for root in [&base, &winner, &loser] {
                publication::put_unstaged_root(store, db, 1, root, certified(writer.as_ref(), root)).await.unwrap();
            }
            let records = CollectionRecords::new(store);

            // When (7, [5; 32]) is published and a losing rival (7, [9; 32]) with a higher digest stays pending
            // for erase jobs, replay selection picks the published winner rather than the pending loser.
            records.write_root_register(db, 1, [(4, [3; 32]), (7, [5; 32])], [(7, [9; 32])]).await.unwrap();
            let selected = newest_replay_base(store, db, None).await.unwrap().undamaged().unwrap().unwrap();
            assert_eq!((selected.through, selected.catalog().unwrap()), (Lsn(7), [5; 32]));

            // While two pending uploads share cut 7 with no published winner yet, neither is unambiguous;
            // replay selection falls back to the prior covered cut at 4.
            records.write_root_register(db, 1, [(4, [3; 32])], [(7, [5; 32]), (7, [9; 32])]).await.unwrap();
            let fallback = newest_replay_base(store, db, None).await.unwrap().undamaged().unwrap().unwrap();
            assert_eq!((fallback.through, fallback.catalog().unwrap()), (Lsn(4), [3; 32]));
        }

        /// A birth root answers below a damaged root while no root is published. After that only an empty birth does.
        #[tokio::test]
        async fn an_empty_birth_root_answers_below_a_damaged_first_root() {
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let store = rtdb_unit_store::memory::writer();
            let store = store.as_ref();
            let birth = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
            crate::durable_roots::put_birth_root(store, db, &birth, None).await.unwrap();
            let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
            store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
            let records = CollectionRecords::new(store);
            for (published, pending) in [(None, Some((7, [8; 32]))), (Some((7, [8; 32])), None)] {
                records.write_root_register(db, 1, published, pending).await.unwrap();
                let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
                assert!(damage.is_some());
                assert_eq!(image.unwrap().object(), birth.object());
            }
        }

        /// One damaged object hides no other root, and it is never taken as absent.
        #[tokio::test]
        async fn a_damaged_root_object_stops_no_search_that_another_root_answers() {
            use crate::durable_roots::{newest_checkpoint, newest_cold, newest_readable, publication, root_objects};

            let db = Uuid::from_u128(1);
            let (_, _log, writer) = seven_records(db).await;
            // This store holds no birth root, which would answer below the damaged one.
            let store = rtdb_unit_store::memory::writer();
            let store = store.as_ref();
            let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
            store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
            assert!(newest_readable(store, db).await.unwrap().is_some_and(|root| root.is_err()), "a damaged root is listed");
            assert!(newest_cold(store, db).await.is_err());
            assert!(newest_checkpoint(store, db).await.is_err(), "no other root answers");
            assert!(newest_readable(store, Uuid::from_u128(2)).await.unwrap().is_none());

            let base = root_at(4, 3);
            publication::put_unstaged_root(store, db, 1, &base, certified(writer.as_ref(), &base)).await.unwrap();
            assert_eq!(newest_checkpoint(store, db).await.unwrap().map(|checkpoint| checkpoint.through), Some(Lsn(4)));
            assert_eq!(newest_cold(store, db).await.unwrap(), Some(ColdRoot::Root(base.clone())));
            let (image, damage) = crate::durable_roots::newest_replay_base(store, db, None).await.unwrap().or_older();
            assert!(damage.is_some() && image.is_some(), "without a register nothing was released");
            let below = crate::durable_roots::newest_replay_base(store, db, Some(Lsn(4))).await.unwrap();
            assert!(below.undamaged().unwrap().is_some());
            let listed = root_objects(store, db).await.unwrap();
            assert_eq!(listed.len(), 2);
            assert!(matches!(&listed[0].1, Ok(ColdRoot::Root(root)) if *root == base));
            assert!(listed[1].0 == damaged && listed[1].1.is_err(), "the damaged object keeps its place");
        }

        /// An empty birth names no database, so only the digest tells one database's from another's.
        #[tokio::test]
        async fn a_birth_object_opens_only_whole_and_only_for_its_database() {
            let (db, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
            let image = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
            let bytes = image.stored_bytes(db).unwrap();
            let key = birth_object_path(db).unwrap().key().clone();
            assert_eq!(RootObject::stored(db, &key, &bytes).unwrap(), image);
            assert_eq!(bytes.len(), image.object().encode().unwrap().len() + 32);
            assert!(RootObject::stored(other, birth_object_path(other).unwrap().key(), &bytes).is_err());
            assert!(RootObject::stored(db, &key, &image.object().encode().unwrap()).is_err(), "a birth without its digest");
            for at in 0..bytes.len() {
                let mut damaged = bytes.to_vec();
                damaged[at] ^= 1;
                assert!(RootObject::stored(db, &key, &damaged).is_err(), "byte {at}");
                assert!(RootObject::stored(db, &key, &bytes[..at]).is_err(), "length {at}");
            }
        }

        /// A delayed upload whose root the register released, or that a later epoch took over, writes no object.
        #[tokio::test]
        async fn a_released_root_is_not_written_late() {
            use crate::durable_roots::publication;
            use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_RELEASED};

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            let root = root_at(7, 8);
            let records = CollectionRecords::new(store);
            let put = async || publication::put_unstaged_root(store, db, 1, &root, certified(writer.as_ref(), &root)).await;
            records.write_root_register(db, 1, [], None).await.unwrap();
            assert_eq!(put().await.unwrap_err().code, ROOT_RELEASED);
            records.write_root_register(db, 2, [], Some((7, [8; 32]))).await.unwrap();
            assert_eq!(put().await.unwrap_err().code, ROOT_RELEASED);
            assert!(object_keys_at(store, db, Lsn(7)).await.unwrap().is_empty());
        }

        /// 13 F13-13, C02-1, C02-2, C02-4, C02-6: an erase overtakes a root at 7 and its replacement publishes at 7. Both
        /// copies are certified and listed, so one of the two arms below has the unpublished copy sorting last; the point
        /// is the registered copy in both. With either copy only pending the point is the published root at 4, with
        /// nothing registered it is the birth, and a fork edge keeps the root it pins.
        #[tokio::test]
        async fn a_durable_point_is_an_owned_root_whichever_certified_copy_sorts_last() {
            use crate::durable_roots::publication;
            use rtdb_lineage::lineage;
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            for root in [root_at(4, 3), root_at(7, 8), root_at(7, 9)] {
                publication::put_unstaged_root(store, db, 1, &root, certified(writer.as_ref(), &root)).await.unwrap();
            }
            let records = CollectionRecords::new(store);
            let install = async |at: u64, digest: [u8; 32], pending: Option<(u64, [u8; 32])>| {
                records.write_root_register(db, 1, [], pending).await.unwrap();
                let checkpoint = certified(writer.as_ref(), &root_at(at, digest[0]));
                assert_eq!(records.wake_checkpoint(db, AppendAuthority::fixture(1), (at, digest), &checkpoint).await.unwrap(), Some((at, digest)));
            };
            assert_eq!(point_of(store, db).await, None, "three certified objects and no registered root: the birth is the point");
            for (published, overtaken) in [([8; 32], [9; 32]), ([9; 32], [8; 32])] {
                install(7, published, None).await;
                assert_eq!(point_of(store, db).await, Some((7, published)));
                install(4, [3; 32], Some((7, overtaken))).await;
                assert_eq!(point_of(store, db).await, Some((4, [3; 32])), "a pending root is no point, whatever its certificate says");
            }

            install(7, [8; 32], None).await;
            let pinned = crate::durable_roots::retained::RegisteredRetainedRoot::require(store, db, Lsn(7), [8; 32]).await.unwrap();
            pinned.pin_fork(store, Uuid::from_u128(2), 10).await.unwrap();
            install(4, [3; 32], None).await;
            assert_eq!(point_of(store, db).await, Some((7, [8; 32])), "the point never falls below a live fork's root");
            install(7, [9; 32], None).await;
            assert_eq!(point_of(store, db).await, Some((7, [9; 32])), "the root published later at that position supersedes the pinned copy");
            lineage::withdraw_edge(store, db, Uuid::from_u128(2)).await.unwrap();
            assert_eq!(point_of(store, db).await, Some((7, [9; 32])));

            // 13 N13-7: a fork that died between its provisional pin and the admission.
            install(4, [3; 32], Some((7, [8; 32]))).await;
            let pin = lineage::begin_fork_root_pin(store, db, Uuid::from_u128(3), 11, (7, [8; 32])).await.unwrap();
            assert_eq!(point_of(store, db).await, Some((4, [3; 32])), "a birth refuses the pin, so the point is not it");
            assert!(pin.admit(store).await.unwrap().is_some());
            assert_eq!(point_of(store, db).await, Some((7, [8; 32])), "control: the admitted pin is owned");
        }

        /// The records are read, then a publication retires the root they named and a collection deletes its object.
        #[tokio::test]
        async fn a_durable_point_follows_a_publication_between_its_two_reads() {
            use crate::durable_roots::{newest_owned_root, owned_since, publication};
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let units = MemoryUnits::new();
            let (store, _log, writer) = records_in(&units, db, 7).await;
            let store = store.as_ref();
            for root in [root_at(4, 3), root_at(7, 8)] {
                publication::put_unstaged_root(store, db, 1, &root, certified(writer.as_ref(), &root)).await.unwrap();
            }
            let records = CollectionRecords::new(store);
            let install = async |at: u64, digest: [u8; 32]| {
                records.write_root_register(db, 1, [], None).await.unwrap();
                let checkpoint = certified(writer.as_ref(), &root_at(at, digest[0]));
                assert_eq!(records.wake_checkpoint(db, AppendAuthority::fixture(1), (at, digest), &checkpoint).await.unwrap(), Some((at, digest)));
            };
            install(4, [3; 32]).await;
            let before_publication = newest_owned_root(store, db).await.unwrap();
            let before_release = newest_owned_root(store, db).await.unwrap();
            for key in object_keys_at(store, db, Lsn(4)).await.unwrap() { units.retire(&key).await.unwrap(); }

            install(7, [8; 32]).await;
            let later = owned_since(store, db, before_publication).await.unwrap().expect("the later root is owned");
            assert_eq!(later.through, Lsn(7));

            records.write_root_register(db, 1, [], None).await.unwrap();
            assert!(owned_since(store, db, before_release).await.unwrap().is_none(), "no root is owned any more, so the birth is the point");
        }

        #[tokio::test]
        async fn a_later_checkpoint_cannot_move_a_catalog_to_its_own_cut() {
            use crate::durable_roots::publication::PublishedCheckpoint;
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let units = MemoryUnits::new();
            let (store, _log, writer) = records_in(&units, db, 4).await;
            let exact = root_at(4, 3);
            let checkpoint = certified(writer.as_ref(), &exact);
            let mut older = exact.clone();
            older.root_publish.through = rtdb_value::coord::Lsn(3);
            let other = certified(writer.as_ref(), &older);
            publication::put_unstaged_root(&store, db, 1, &exact, checkpoint.clone()).await.unwrap();
            publication::put_unstaged_root(&store, db, 2, &older, other.clone()).await.unwrap();
            let registered = (4, [3; 32]);
            let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
            history.publish(5, registered).unwrap();
            history.cover(6, 5, registered).unwrap();
            CollectionRecords::new(&store).register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&history, Some(registered), None, &Default::default())).await.unwrap();
            let segment = writer.segment().id;
            assert_eq!(PublishedCheckpoint::of(&store, db, &exact.root_publish).await.unwrap().unwrap().checkpoint(), &checkpoint);
            let handover = PublishedCheckpoint::newest_in(&store, db, segment).await.unwrap().unwrap();
            assert_eq!(handover.checkpoint(), &checkpoint);
            assert_eq!(durable_point(&store, db).await.unwrap().unwrap().basis.own_checkpoint(), Some(&checkpoint));
            let exact_image = object_at(&store, db, Lsn(4), RootNamed::Catalog([3; 32])).await.unwrap();
            let bytes = exact_image.object().encode().unwrap();
            units.retire(&root_key(db, Lsn(4), 1, [3; 32], &bytes).unwrap()).await.unwrap();
            assert!(PublishedCheckpoint::of(&store, db, &exact.root_publish).await.unwrap().is_none());
            assert!(PublishedCheckpoint::newest_in(&store, db, segment).await.unwrap().is_none());
            assert!(durable_point(&store, db).await.is_err());
            // The other image remains readable under its own exact reference.
            assert!(object_at(&store, db, Lsn(4), RootNamed::Cut(&checkpoint_cut(&other))).await.is_ok());
        }

        #[tokio::test]
        async fn a_wake_cannot_publish_the_inner_catalog_at_a_different_cut() {
            let db = Uuid::from_u128(1);
            let (store, _, writer) = seven_records(db).await;
            let mut root = root_at(7, 3);
            root.root_publish.through = rtdb_value::coord::Lsn(6);
            let checkpoint = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(&store, db, 1, &root, checkpoint.clone()).await.unwrap();
            assert!(register_woken_root(&store, db, AppendAuthority::fixture(2), &checkpoint).await.is_err());
            assert!(rtdb_reclaim_ledger::collection::CollectionRecords::new(&store)
                .read_root_register(db).await.unwrap().is_none());
        }

        /// A park sealed its head and a wake continued it, and neither reached its register write: the root is pending,
        /// and the checkpoint the open genesis names is the evidence that publishes it.
        #[tokio::test]
        async fn a_woken_root_left_pending_is_registered_from_the_checkpoint_its_genesis_names() {
            use crate::durable_roots::{publication, register_woken_root};
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            let parked = root_at(7, 8);
            let checkpoint = certified(writer.as_ref(), &parked);
            publication::put_unstaged_root(store, db, 1, &parked, checkpoint.clone()).await.unwrap();
            CollectionRecords::new(store).write_root_register(db, 1, [], Some((7, [8; 32]))).await.unwrap();
            assert_eq!(point_of(store, db).await, None);
            for _ in 0..2 {
                register_woken_root(store, db, AppendAuthority::fixture(2), &checkpoint).await.unwrap();
                assert_eq!(point_of(store, db).await, Some((7, [8; 32])));
            }
            let mut absent = checkpoint;
            absent.opaque_root_digest = [1; 32];
            assert!(register_woken_root(store, db, AppendAuthority::fixture(2), &absent).await.is_err(), "a checkpoint whose root object is gone registers nothing");
            assert_eq!(point_of(store, db).await, Some((7, [8; 32])));
        }

        #[tokio::test]
        async fn a_wake_refuses_a_cut_whose_registered_winner_is_another_root() {
            use crate::durable_roots::{publication, register_woken_root};
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let store = store.as_ref();
            let parked = root_at(7, 8);
            let checkpoint = certified(writer.as_ref(), &parked);
            publication::put_unstaged_root(store, db, 1, &parked, checkpoint.clone()).await.unwrap();
            CollectionRecords::new(store).write_root_register(db, 1, [(7, [9; 32])], None).await.unwrap();
            let refused = register_woken_root(store, db, AppendAuthority::fixture(2), &checkpoint).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::BASIS_RETIRED);
            assert!(!CollectionRecords::new(store).read_root_register(db).await.unwrap().unwrap().selects_seal(&checkpoint));
        }

        /// C10-1 (spec/reclamation.allium `DropRestsOnAPublishedRoot`): a root certified at 7 whose `RootPublish` never
        /// landed is the newest checkpoint any object carries (the negative control), but a drop's coverage and a
        /// segment's handover are the published root's at 4. An overtaken twin of the published root, one catalog at one
        /// position under another publication, is not it, and registration as pending publishes nothing.
        #[tokio::test]
        async fn a_drop_rests_on_the_published_root_not_a_newer_unpublished_one() {
            use crate::durable_roots::{RootRef, newest_checkpoint, publication::{self, PublishedCheckpoint}};
            use rtdb_reclaim_ledger::collection::CollectionRecords;

            let db = Uuid::from_u128(1);
            let (store, _log, writer) = seven_records(db).await;
            let certify = |root: &RootRef| certified(writer.as_ref(), root);
            let (published, overtaken) = (root_at(4, 3), root_at(7, 9));
            let mut twin = published.clone();
            twin.root_publish.writer_history_floor = 1;
            let segment = writer.segment().id;
            let (covering, beside) = (certify(&published), certify(&twin));
            publication::put_unstaged_root(store.as_ref(), db, 1, &published, covering.clone()).await.unwrap();
            publication::put_unstaged_root(store.as_ref(), db, 1, &twin, beside.clone()).await.unwrap();
            publication::put_unstaged_root(store.as_ref(), db, 1, &overtaken, certify(&overtaken)).await.unwrap();
            let of = async |publish: &rtdb_catalog::publish::RootPublish| PublishedCheckpoint::of(store.as_ref(), db, publish).await.unwrap();
            let handover = async |segment: logkeeper_contract::SegmentId| PublishedCheckpoint::newest_in(store.as_ref(), db, segment).await.unwrap();

            assert_eq!(of(&published.root_publish).await, None, "a certified object publishes nothing before its registration");
            assert_eq!(handover(segment).await, None);
            let records = CollectionRecords::new(store.as_ref());
            let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
            let first = (4, [3; 32]);
            let later = (7, [9; 32]);
            history.publish(5, first).unwrap();
            history.cover(6, 5, first).unwrap();
            records.register_writer_roots(db, AppendAuthority::fixture(1), &WriterRoots::fixture(&history, Some(first), Some(later), &Default::default())).await.unwrap();

            assert_eq!(newest_checkpoint(store.as_ref(), db).await.unwrap().map(|checkpoint| checkpoint.through), Some(Lsn(7)));
            assert_eq!(of(&published.root_publish).await.map(PublishedCheckpoint::into_checkpoint), Some(covering.clone()));
            assert_eq!(of(&twin.root_publish).await.map(PublishedCheckpoint::into_checkpoint), Some(beside),
                "each publication finds its own object, where the catalog digest alone would answer both with one");
            assert_eq!(of(&overtaken.root_publish).await, None, "a pending root is not published");
            assert_eq!(of(&root_at(5, 3).root_publish).await, None);
            assert_eq!(handover(segment).await.map(|published| published.checkpoint().through), Some(Lsn(4)));
            assert_eq!(handover(logkeeper_contract::SegmentId(segment.0 ^ 1)).await, None, "another segment's root hands nothing over");

            let stale = of(&twin.root_publish).await.unwrap();
            let admission = records.admit_park(db, AppendAuthority::fixture(2), first.0).await.unwrap();
            let stored = parked_object(&records, db, 2, &covering).await;
            records.park_checkpoint(db, AppendAuthority::fixture(2), first, &covering, admission, stored).await.unwrap();
            let register = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(stale.published_cut(&register), None);
            assert_eq!(of(&twin.root_publish).await, None);
            assert_eq!(of(&published.root_publish).await.unwrap().checkpoint(), &covering);
            assert_eq!(handover(segment).await.unwrap().checkpoint(), &covering);

            history.publish(8, later).unwrap();
            history.cover(9, 8, later).unwrap();
            records.register_writer_roots(db, AppendAuthority::fixture(3), &WriterRoots::fixture(&history, Some(later), None, &Default::default())).await.unwrap();
            assert_eq!(of(&overtaken.root_publish).await.map(|published| published.checkpoint().through), Some(Lsn(7)));
            assert_eq!(handover(segment).await.map(|published| published.checkpoint().through), Some(Lsn(7)));
        }

        #[tokio::test]
        async fn an_unflushed_loss_successor_raises_witnessed_floor_monotonically_for_fork_and_imported_roots() {
            use crate::durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, ImportedRoot, RootBasis, publication, put_birth_root, put_unflushed_loss_successor};
            use rtdb_reclaim_ledger::collection::CollectionRecords;
            use rtdb_value::timestamp::Timestamp;

            let [parent, lost_fork, fork_succ, fork_high, fork_high_succ, fork_lowered] =
                [10, 11, 12, 13, 14, 15].map(Uuid::from_u128);
            let [imp_succ, imp_high, imp_high_succ, imp_lowered] =
                [20, 21, 22, 23].map(Uuid::from_u128);
            let (store, log, writer) = seven_records(parent).await;
            let witnessed = rtdb_log::KeeperTime::new(&log).witness().await.unwrap();
            assert!(witnessed.lower() > Timestamp(10));

            let root = root_at(7, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(store.as_ref(), parent, 1, &root, checkpoint.clone()).await.unwrap();
            CollectionRecords::new(store.as_ref()).wake_checkpoint(parent, AppendAuthority::fixture(1), (7, [3; 32]), &checkpoint).await.unwrap().unwrap();
            let basis = RootBasis::Fork { parent: Box::new(checkpoint) };

            let base_fork = ForkRoot {
                parent, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(10), terms: terms(),
                filtered: None, shared: None, owed: Vec::new(), custody_edep: None,
                witnessed_floor: Some(Timestamp(10)),
            };
            let lost_fork_birth = ColdImage::of(&ColdRoot::Fork(base_fork.clone()), basis.clone()).unwrap();
            put_birth_root(store.as_ref(), lost_fork, &lost_fork_birth, None).await.unwrap();
            let succ_cold = put_unflushed_loss_successor(store.as_ref(), lost_fork, fork_succ, witnessed, None).await.unwrap();
            let ColdRoot::Fork(succ_fork) = succ_cold.decode().unwrap() else { unreachable!() };
            assert_eq!(succ_fork.witnessed_floor, Some(witnessed.lower()));

            let mut twin = root.clone();
            twin.root_publish.writer_history_floor = 1;
            let other = certified(writer.as_ref(), &twin);
            publication::put_unstaged_root(store.as_ref(), parent, 2, &twin, other.clone()).await.unwrap();
            let substituted = ColdImage::of(&ColdRoot::Fork(succ_fork),
                RootBasis::Fork { parent: Box::new(other) }).unwrap();
            assert_eq!(
                put_birth_root(store.as_ref(), Uuid::from_u128(16), &substituted, Some(witnessed)).await.unwrap_err().code,
                crate::errors::BASIS_RETIRED,
            );

            let lowered_fork = ColdImage::of(&ColdRoot::Fork(ForkRoot {
                cut: base_fork.loss_cut(lost_fork), witnessed_floor: Some(Timestamp(5)), ..base_fork.clone()
            }), basis.clone()).unwrap();
            assert_eq!(
                put_birth_root(store.as_ref(), fork_lowered, &lowered_fork, Some(witnessed)).await.unwrap_err().code,
                crate::errors::BASIS_RETIRED,
            );

            let higher = Timestamp(witnessed.lower().0.saturating_add(10_000_000));
            let high_fork_birth = ColdImage::of(&ColdRoot::Fork(ForkRoot {
                witnessed_floor: Some(higher), ..base_fork
            }), basis).unwrap();
            put_birth_root(store.as_ref(), fork_high, &high_fork_birth, None).await.unwrap();
            let high_succ_cold = put_unflushed_loss_successor(store.as_ref(), fork_high, fork_high_succ, witnessed, None).await.unwrap();
            let ColdRoot::Fork(high_succ_fork) = high_succ_cold.decode().unwrap() else { unreachable!() };
            assert_eq!(high_succ_fork.witnessed_floor, Some(higher));

            let low_imported = ImportedRoot { witnessed_floor: Some(Timestamp(10)), ..imported() };
            let low_imp_birth = ColdImage::of(&ColdRoot::Imported(low_imported.clone()), RootBasis::Empty).unwrap();
            inherit(store.as_ref(), REPLACEMENT).await;
            put_birth_root(store.as_ref(), REPLACEMENT, &low_imp_birth, None).await.unwrap();
            let imp_succ_cold = put_unflushed_loss_successor(store.as_ref(), REPLACEMENT, imp_succ, witnessed, None).await.unwrap();
            let ColdRoot::Imported(succ_imp) = imp_succ_cold.decode().unwrap() else { unreachable!() };
            assert_eq!(succ_imp.witnessed_floor, Some(witnessed.lower()));

            let lowered_imp = ColdImage::of(&ColdRoot::Imported(ImportedRoot {
                lost: Some(REPLACEMENT), witnessed_floor: Some(Timestamp(5)), ..low_imported
            }), RootBasis::Empty).unwrap();
            assert_eq!(
                put_birth_root(store.as_ref(), imp_lowered, &lowered_imp, Some(witnessed)).await.unwrap_err().code,
                crate::errors::BASIS_RETIRED,
            );

            let high_imp = ImportedRoot { owner: imp_high, witnessed_floor: Some(higher), ..imported() };
            let high_imp_birth = ColdImage::of(&ColdRoot::Imported(high_imp), RootBasis::Empty).unwrap();
            put_birth_root(store.as_ref(), imp_high, &high_imp_birth, None).await.unwrap();
            let high_imp_succ_cold = put_unflushed_loss_successor(store.as_ref(), imp_high, imp_high_succ, witnessed, None).await.unwrap();
            let ColdRoot::Imported(high_succ_imp) = high_imp_succ_cold.decode().unwrap() else { unreachable!() };
            assert_eq!(high_succ_imp.witnessed_floor, Some(higher));
        }

        #[tokio::test]
        async fn a_loss_successor_cannot_be_born_below_the_custody_dependency_of_the_lost_birth() {
            use crate::durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, ImportedRoot, RootBasis, publication, put_birth_root, put_unflushed_loss_successor};
            use rtdb_reclaim_ledger::collection::CollectionRecords;
            use rtdb_value::timestamp::Timestamp;

            let [parent, lost_fork, lost_empty] = [30, 31, 32].map(Uuid::from_u128);
            let (store, log, writer) = seven_records(parent).await;
            let store = store.as_ref();
            let witnessed = rtdb_log::KeeperTime::new(&log).witness().await.unwrap();
            let root = root_at(7, 3);
            let checkpoint = certified(writer.as_ref(), &root);
            publication::put_unstaged_root(store, parent, 1, &root, checkpoint.clone()).await.unwrap();
            CollectionRecords::new(store).wake_checkpoint(parent, AppendAuthority::fixture(1), (7, [3; 32]), &checkpoint).await.unwrap().unwrap();
            let fork = ForkRoot {
                parent, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
                window: crate::meta::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(10), terms: terms(),
                filtered: None, shared: None, owed: Vec::new(), custody_edep: Some(9), witnessed_floor: None,
            };
            let on_parent = RootBasis::Fork { parent: Box::new(checkpoint) };
            let imported = ImportedRoot { custody_edep: Some(9), ..imported() };
            let empty = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap()
                .with_birth_custody_edep(Some(9)).unwrap();
            inherit(store, REPLACEMENT).await;
            let births = [
                (lost_fork, ColdImage::of(&ColdRoot::Fork(fork), on_parent).unwrap()),
                (REPLACEMENT, ColdImage::of(&ColdRoot::Imported(imported), RootBasis::Empty).unwrap()),
                (lost_empty, empty),
            ];
            let mut fresh = (40..).map(Uuid::from_u128);
            for (lost, birth) in births {
                put_birth_root(store, lost, &birth, None).await.unwrap();
                let successor = put_unflushed_loss_successor(store, lost, fresh.next().unwrap(), witnessed, Some(4)).await.unwrap();
                let stated = |dependency| {
                    let mut root = successor.decode().unwrap();
                    match &mut root {
                        ColdRoot::Empty { custody_edep, .. } => *custody_edep = dependency,
                        ColdRoot::Fork(fork) => fork.custody_edep = dependency,
                        ColdRoot::Imported(imported) => imported.custody_edep = dependency,
                        ColdRoot::Root(_) => unreachable!("a birth is no root"),
                    }
                    ColdImage::of(&root, successor.basis.clone()).unwrap()
                };
                assert_eq!(stated(Some(9)).root, successor.root, "the greater of the two dependencies is handed on");
                for lower in [None, Some(8)] {
                    let refused = put_birth_root(store, fresh.next().unwrap(), &stated(lower), Some(witnessed)).await;
                    assert_eq!(refused.unwrap_err().code, crate::errors::BASIS_RETIRED, "{lower:?}");
                }
                put_birth_root(store, fresh.next().unwrap(), &stated(Some(10)), Some(witnessed)).await.unwrap();
            }
        }
    }

    const SOURCE: Uuid = Uuid::from_u128(0x51);
    const FOUNDER: Uuid = Uuid::from_u128(0x52);
    const REPLACEMENT: Uuid = Uuid::from_u128(0x53);

    /// A regional replacement's imported birth root at the certified cut version 9, time 17.
    /// The import records the region before it stores the root.
    async fn inherit(store: &UnitStore, replacement: Uuid) {
        let lost = rtdb_lineage::lineage_secrets::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(17), Timestamp(17)).unwrap();
        let region = rtdb_lineage::lineage_secrets::ReplacedRegions::default().followed_by(lost).unwrap();
        rtdb_lineage::lineage_secrets::inherit_birth(store, replacement, FOUNDER, &region).await.unwrap();
    }

    fn imported() -> ImportedRoot {
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(*SOURCE.as_bytes(), 9), system_time: Timestamp(17) };
        let binding = ImageBinding {
            source: SOURCE, lineage: FOUNDER, certificate_digest: [6; 32], base_digest: [7; 32], position: 12, cut,
        };
        let root_publish = RootPublish { frontier: Version(9), through: rtdb_value::coord::Lsn(0), ..root_publish(0) };
        ImportedRoot { owner: REPLACEMENT, terms: terms(), lost: None, binding, root_publish, owed: Vec::new(), custody_edep: None, witnessed_floor: None }
    }

    fn owed(issuer: u128, position: u64, unit: u8) -> AppliedClosure {
        AppliedClosure {
            issuer: Uuid::from_u128(issuer),
            position,
            erase: FamilyEraseEffect { t_e: Timestamp(15), erase_by: Timestamp(30), inflight_micros: 5, units: [[unit; 32]].into() },
        }
    }

    #[test]
    fn an_imported_root_carries_the_family_erases_its_database_owes_from_birth() {
        let owing = ImportedRoot { owed: vec![owed(0x61, 3, 1), owed(0x61, 5, 2), owed(0x62, 1, 3)], ..imported() };
        let root = ColdRoot::Imported(owing.clone());
        assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
        assert_ne!(root.encode().unwrap(), ColdRoot::Imported(imported()).encode().unwrap(), "the owed erases are part of the birth");
        let successor = ColdImage::of(&ColdRoot::Imported(ImportedRoot { lost: Some(REPLACEMENT), ..owing.clone() }), RootBasis::Empty).unwrap();
        let ColdRoot::Imported(inherited) = successor.decode().unwrap() else { unreachable!() };
        assert_eq!(inherited.owed, owing.owed, "an in-Cell successor owes what its predecessor owed");

        for unordered in [
            vec![owed(0x61, 5, 2), owed(0x61, 3, 1)],
            vec![owed(0x61, 3, 1), owed(0x61, 3, 2)],
            vec![owed(0, 3, 1)],
        ] {
            let refused = ImportedRoot { owed: unordered, ..imported() };
            assert_eq!(ColdRoot::Imported(refused).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    #[test]
    fn a_mark_on_a_root_that_carries_none_is_refused() {
        let root = ColdRoot::Root(RootRef {
            history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
        }).encode().unwrap();
        let owing = ColdRoot::Root(RootRef {
            history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: vec![owed(0x61, 3, 1)],
        }).encode().unwrap();
        let empty = ColdImage::empty(DAY, terms()).unwrap().root;
        let mark = |tag: u8| [&[FORMAT, tag][..], &7u64.to_be_bytes()].concat();
        for (tag, bare) in [(STAMPED_BIRTH, &root), (WITNESSED_FLOOR, &root), (STAMPED_BIRTH, &owing), (WITNESSED_FLOOR, &owing), (WITNESSED_FLOOR, &empty)] {
            assert_eq!(ColdRoot::decode(&[&mark(tag)[..], bare].concat()).unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    #[test]
    fn a_root_spelled_another_way_is_refused_wherever_it_is_read() {
        let root = ColdRoot::Root(RootRef {
            history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
        }).encode().unwrap();
        // A protobuf field that no reader knows. The publication decodes without it.
        let padded = [&root[..], &[0xf8, 0x7f, 0]].concat();
        assert!(ColdRoot::decode(&padded).is_err());
        assert!(ColdImage { root: padded.into(), basis: RootBasis::Empty, through: Lsn(10), last_masking: Lsn(8) }.decode().is_err());
    }

    #[test]
    fn a_recovered_root_and_a_fork_of_it_carry_owed_family_erases_and_a_root_owing_none_keeps_its_bytes() {
        let debt = vec![owed(0x61, 3, 1), owed(0x62, 1, 3)];
        let root = RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: debt.clone() };
        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head, depth: 1, window: DAY,
            birth_time: Timestamp(42), terms: terms(), filtered: None, shared: None, owed: debt.clone(), custody_edep: None, witnessed_floor: None,
        };
        let stamped = ForkRoot { custody_edep: Some(4), witnessed_floor: Some(Timestamp(999)), ..fork.clone() };
        for owing in [ColdRoot::Root(root.clone()), ColdRoot::Fork(fork.clone()), ColdRoot::Fork(stamped)] {
            let encoded = owing.encode().unwrap();
            assert_eq!(ColdRoot::decode(&encoded).unwrap(), owing);
            assert_eq!(owing.owed(), debt);
            for len in 0..encoded.len() {
                assert!(ColdRoot::decode(&encoded[..len]).is_err());
            }
        }

        let bare = ColdRoot::Root(RootRef { owed: Vec::new(), ..root.clone() }).encode().unwrap();
        assert_eq!(bare[..2], [FORMAT, ROOT]);
        assert!(ColdRoot::decode(&bare).unwrap().owed().is_empty());
        let empty = [&[FORMAT, OWING, 0, 0, 0, 0][..], &bare[..]].concat();
        assert!(ColdRoot::decode(&empty).is_err(), "a root that owes nothing has one encoding");
        let owing = ColdRoot::Root(root.clone()).encode().unwrap();
        let list = owing.len() - bare.len();
        assert!(ColdRoot::decode(&[&owing[..list], &owing[..]].concat()).is_err(), "only a bare root owes");
        for unordered in [vec![owed(0x61, 5, 2), owed(0x61, 3, 1)], vec![owed(0x61, 3, 1), owed(0x61, 3, 2)]] {
            let refused = ColdRoot::Root(RootRef { owed: unordered, ..root.clone() });
            assert_eq!(refused.encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    #[test]
    fn an_imported_root_round_trips_and_names_its_own_catalog_at_position_zero() {
        let root = ColdRoot::Imported(imported());
        assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
        let successor = ColdRoot::Imported(ImportedRoot { lost: Some(REPLACEMENT), owner: REPLACEMENT, ..imported() });
        assert_eq!(ColdRoot::decode(&successor.encode().unwrap()).unwrap(), successor);
        let image = ColdImage::of(&root, RootBasis::Empty).unwrap();
        assert_eq!((image.through, image.last_masking), (Lsn(0), Lsn(0)));
        assert_eq!((root.object_position(), root.depth(), root.lost(), root.birth_window()), (Lsn(0), 0, None, None));
        assert_eq!(successor.lost(), Some(REPLACEMENT));
        assert_eq!(cold_root_time(&root.encode().unwrap()).unwrap(), Some(17));
        let ColdRoot::Imported(imported) = root else { unreachable!() };
        assert_eq!(imported.catalog_root(), crate::catalog::roots::root(REPLACEMENT, &imported.root_publish));
        assert_eq!((imported.birth_version(), imported.predecessor()), (Version(9), SOURCE));
        let stamped = image.with_birth_custody_edep(Some(4)).unwrap();
        assert!(matches!(stamped.decode().unwrap(), ColdRoot::Imported(ImportedRoot { custody_edep: Some(4), .. })));
        let floored = ColdRoot::Imported(ImportedRoot { witnessed_floor: Some(Timestamp(777)), custody_edep: Some(4), ..imported });
        assert_eq!(ColdRoot::decode(&floored.encode().unwrap()).unwrap(), floored);
    }

    #[test]
    fn an_imported_root_off_its_certified_cut_is_refused() {
        let off_version = ImportedRoot { root_publish: RootPublish { frontier: Version(10), ..imported().root_publish }, ..imported() };
        let off_time = ImportedRoot { root_publish: RootPublish { t_through: Timestamp(18), ..imported().root_publish }, ..imported() };
        let off_position = ImportedRoot { root_publish: RootPublish { through: rtdb_value::coord::Lsn(1), ..imported().root_publish }, ..imported() };
        let own_source = ImportedRoot { owner: SOURCE, ..imported() };
        for refused in [off_version, off_time, off_position, own_source] {
            assert_eq!(ColdRoot::Imported(refused).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
        }
    }

    /// Unrun. A create attempt that slept through the disposal of its id is refused and takes its birth record back. The
    /// birth root is for the disposal and the timer of the attempt, which close its name.
    #[tokio::test]
    async fn a_create_attempt_after_the_disposal_is_refused_and_leaves_nothing() {
        use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};

        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let cold = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
        put_birth_root(&store, db, &cold, None).await.unwrap();
        records.write_tombstone(db, None, DisposalEnd::DeclaredLoss).await.unwrap();
        assert!(rtdb_lineage::lineage::spend(&store, db).await.unwrap());
        let late = async || put_birth_root(&store, db, &cold, None).await.unwrap_err().code;
        assert_eq!(late().await, rtdb_lineage::errors::LINEAGE_UNLINKED);
        assert!(birth_object(&store, db).await.unwrap().is_some(), "the disposal still reads the birth under its tombstone");

        records.prepare_declared_loss_completion(db, 7, rtdb_log::WitnessedDeadline::from_micros(20)).await.unwrap();
        rtdb_lineage::lineage::remove(&store, db).await.unwrap();
        records.forget_tombstones(records.tombstones(db).await.unwrap()).await.unwrap();
        // The birth object and the record stand for what the late attempt wrote before it stopped.
        assert_eq!(late().await, rtdb_lineage::errors::LINEAGE_UNLINKED);
        assert!(!rtdb_lineage::lineage_secrets::has_birth(&store, db).await.unwrap());
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert!(birth_object(&store, db).await.unwrap().is_none());
        assert_eq!(late().await, rtdb_lineage::errors::LINEAGE_UNLINKED);
        assert!(Passthrough::birth_root(db).unwrap().write(&store, Bytes::from_static(b"late")).await.is_err());
    }

    #[tokio::test]
    async fn an_imported_birth_joins_the_inherited_family_and_a_repeat_is_a_retry() {
        let store = rtdb_unit_store::memory::units();
        let cold = ColdImage::of(&ColdRoot::Imported(imported()), RootBasis::Empty).unwrap();
        assert!(put_birth_root(&store, REPLACEMENT, &cold, None).await.is_err(), "the region it was taken from is recorded first");
        inherit(&store, REPLACEMENT).await;
        put_birth_root(&store, REPLACEMENT, &cold, None).await.unwrap();
        put_birth_root(&store, REPLACEMENT, &cold, None).await.unwrap();
        assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(&store, REPLACEMENT).await.unwrap(), FOUNDER);
        assert_eq!(birth_object(&store, REPLACEMENT).await.unwrap(), Some(cold.clone()));
        // No lineage manifest names a source that was never born in this storage domain.
        assert!(rtdb_lineage::lineage::lineage(&store, REPLACEMENT).await.unwrap().born_of.is_none());
        let other = ImportedRoot { binding: ImageBinding { base_digest: [8; 32], ..imported().binding }, ..imported() };
        let other = ColdImage::of(&ColdRoot::Imported(other), RootBasis::Empty).unwrap();
        assert!(put_birth_root(&store, REPLACEMENT, &other, None).await.is_err(), "another import's root is refused");
    }
}
