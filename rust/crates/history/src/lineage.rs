#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod chain_page;
pub mod retained;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod birth_image;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_genesis;
pub mod fork_pins;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_wire;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod imported;
pub mod restore;
mod restore_fields;
mod audience;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement;
mod statement_text;

pub use birth::{Birth, FilterDigest, ForkOrigin, ForkPoint, ForkedBirth, LineagePolicy, LossStart};
pub use fork_genesis::{ForkCatalog, ForkGenesis};
pub use imported::Imported;
pub use audience::Audience;
pub use statement::{AdmittedDigest, AdmittedTerms, AudienceDigest, AudienceSalt, AudienceSeed, BirthStatement, BirthTerms};
use crate::fork_filter::ForkScopeFilter;
use fork_pins::PinnedRoot;
use fork_wire::{ForkCatalogRecord, ForkFilterOpeningRecord, ForkMaterializedRecord, ForkPinnedRecord, ForkReleasedRecord};
pub use restore::{KeptFork, RestoreCutProof, RestoreScopeChange, Restored, RestoredCutSeal, restore_cap_time_micros};

use sha2::{Digest, Sha256};
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_value::{
    coord::{DatabaseId, Lsn, Version},
    error::{Anomaly, Result},
};

use crate::{
    Entry,
    schemas::{
        BIRTH_ID, BIRTH_NAME, FORK_CATALOG_ID, FORK_CATALOG_NAME, FORK_FILTER_OPENING_ID,
        FORK_FILTER_OPENING_NAME, FORK_MATERIALIZED_ID, FORK_MATERIALIZED_NAME, FORK_PINNED_ID,
        FORK_PINNED_NAME, FORK_RELEASED_ID, FORK_RELEASED_NAME,
    },
};

pub use crate::basis::interval::RestoreMark;

/// Nominal reservation lifetime from the first request for a caller-chosen
/// database id, in microseconds. A draining pool can end the reservation
/// earlier. Declared genesis databases are exempt. Elapsed time alone is
/// never evidence that a specific birth ended unborn.
pub const UNBORN_HOLD_MICROS: i64 = 7 * 24 * 60 * 60 * 1_000_000;

/// Why a child database is born, chosen at its birth and fixed for its life.
///
/// It decides who owns the duties the parent had accepted at the cut. One database at most may own a duty that leads to
/// outside work, so a child takes the parent's duties only where it takes the parent's place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ForkPurpose {
    /// The child continues the database: every row deadline and change interest live at the cut is its own, under its own events.
    Continue,
    /// The child branches from the database, which keeps its duties: the child has no row deadline and no change interest
    /// until it writes one.
    Branch,
}

impl From<[u8; 32]> for FilterDigest {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

/// Shows which filter a signed fork point was narrowed by: the clear filter with the salt of its digest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkBirthProof {
    filter: ForkScopeFilter,
    salt: [u8; 32],
}

impl ForkBirthProof {
    /// `salt` is the one that [`fork_filter_salt`] derives, never the salt of the birth record itself.
    pub fn new(filter: ForkScopeFilter, salt: [u8; 32]) -> Self { Self { filter, salt } }

    /// The proof that [`Self::canonical_filter`] and [`Self::salt`] were taken from. Refuses any other form of the filter.
    pub fn from_canonical(filter: &[u8], salt: [u8; 32]) -> Result<Self> {
        Ok(Self { filter: ForkScopeFilter::from_split_bytes(filter)?, salt })
    }

    /// Match the exact admitted selection and its signed commitment together.
    /// No opening or digest stands in for an unfiltered birth.
    pub fn admit_inheritance(
        selected: Option<&ForkScopeFilter>, signed: Option<FilterDigest>, canonical: &[u8], salt: [u8; 32],
    ) -> Result<FilterDigest> {
        let digest = signed.ok_or_else(unopened_filter)?;
        let proof = Self::from_canonical(canonical, salt)?;
        if Some(proof.filter()) != selected || !proof.verifies(digest)? { return Err(unopened_filter()); }
        Ok(digest)
    }

    pub fn filter(&self) -> &ForkScopeFilter { &self.filter }

    pub fn into_filter(self) -> ForkScopeFilter { self.filter }

    pub fn canonical_filter(&self) -> Result<Vec<u8>> { self.filter.split_bytes() }

    pub fn salt(&self) -> &[u8; 32] { &self.salt }

    pub fn verifies(&self, digest: FilterDigest) -> Result<bool> {
        Ok(digest == self.digest()?)
    }

    pub fn digest(&self) -> Result<FilterDigest> { Ok(FilterDigest(fork_filter_digest(&self.salt, &self.filter)?)) }
}

impl Schema for ForkBirthProof {
    const NAME: &'static str = FORK_FILTER_OPENING_NAME;
    const ID: SchemaId = FORK_FILTER_OPENING_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkFilterOpeningRecord { salt: self.salt, filter: &self.canonical_filter()? }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let opening = ForkFilterOpeningRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork-filter opening does not decode: {error}")))?;
        Self::from_canonical(opening.filter, opening.salt)
    }
}

impl Schema for ForkCatalog {
    const NAME: &'static str = FORK_CATALOG_NAME;
    const ID: SchemaId = FORK_CATALOG_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkCatalogRecord { through: self.through.0, root: self.root, cap_time: self.cap_time }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let catalog = ForkCatalogRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork catalog does not decode: {error}")))?;
        Ok(Self { through: Lsn(catalog.through), root: catalog.root, cap_time: catalog.cap_time })
    }
}

/// A sharing fork pin in the parent database.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkPinned {
    pub child: DatabaseId,
    pub pin: PinnedRoot,
}

impl ForkPinned {
    pub const fn new(child: DatabaseId, root_lsn: Lsn, root: [u8; 32]) -> Self {
        Self { child, pin: PinnedRoot { at: root_lsn, root } }
    }
}

impl Schema for ForkPinned {
    const NAME: &'static str = FORK_PINNED_NAME;
    const ID: SchemaId = FORK_PINNED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkPinnedRecord { child: self.child.0, at: self.pin.at.0, root: self.pin.root }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let pin = ForkPinnedRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork pin does not decode: {error}")))?;
        Ok(Self::new(DatabaseId(pin.child), Lsn(pin.at), pin.root))
    }
}

/// Releases the fork pin held for `child` once the child has its own registered root or has been disposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkReleased {
    pub child: DatabaseId,
}

impl Schema for ForkReleased {
    const NAME: &'static str = FORK_RELEASED_NAME;
    const ID: SchemaId = FORK_RELEASED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkReleasedRecord { child: self.child.0 }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let released = ForkReleasedRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork release does not decode: {error}")))?;
        Ok(Self { child: DatabaseId(released.child) })
    }
}

/// Drops inherited fork caps at or below `at` once the child has rewritten every capped file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkMaterialized {
    pub at: Version,
}

impl Schema for ForkMaterialized {
    const NAME: &'static str = FORK_MATERIALIZED_NAME;
    const ID: SchemaId = FORK_MATERIALIZED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkMaterializedRecord { at: self.at.0 }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let materialized = ForkMaterializedRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork materialization does not decode: {error}")))?;
        Ok(Self { at: Version(materialized.at) })
    }
}

impl ForkGenesis {
    pub fn encode(origin: ForkedBirth, catalog: ForkCatalog, opening: Option<&ForkBirthProof>) -> Result<(Self, Entry)> {
        let genesis = Self::check(origin, catalog, shown(opening)?)?;
        let mut sections = vec![Framed::encode(&catalog)?];
        if let Some(opening) = opening {
            sections.push(Framed::encode(opening)?);
        }
        Ok((genesis, Entry::new(sections)?))
    }

    pub fn decode(origin: ForkedBirth, body: &Entry) -> Result<(Self, Option<ForkBirthProof>)> {
        let catalog = body.section(ForkCatalog::NAME).ok_or_else(|| invalid("A fork genesis requires its catalog"))?.decode()?;
        let opening: Option<ForkBirthProof> = body.section(ForkBirthProof::NAME).map(|section| section.decode()).transpose()?;
        if !crate::frame_header::commitment::genesis_section_count_valid(body.sections().len(), opening.is_some()) {
            return Err(invalid("A fork genesis contains an unexpected section"));
        }
        let genesis = Self::check(origin, catalog, shown(opening.as_ref())?)?;
        Ok((genesis, opening))
    }
}

fn shown(opening: Option<&ForkBirthProof>) -> Result<Option<FilterDigest>> { opening.map(ForkBirthProof::digest).transpose() }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn imported_catalog() -> Anomaly { invalid("An imported genesis cannot carry a fork catalog") }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unsigned_cut() -> Anomaly { invalid("A fork catalog requires a signed parent cut") }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unsigned_cap() -> Anomaly { invalid("The fork cut time disagrees with the pinned catalog cap") }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unopened_filter() -> Anomaly { invalid("The fork entry does not open its signed filter digest") }

pub fn fork_filter_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/fork-filter-salt/v1\0", &[record_salt])
}

pub fn fork_filter_digest(salt_f: &[u8; 32], filter: &ForkScopeFilter) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/fork-filter/v3\0", &[salt_f, &filter.split_bytes()?]))
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

impl Birth {
    /// Shortest canonical encoding of any valid `Birth` (`Created` with 16-byte database, small epoch, lineage policy and
    /// the 32-byte statement and audience digest).
    pub const MIN_CANONICAL_BYTES: usize = 24 + 2 * 34;

    /// A loss has either a filter commitment or an imported root, each a 32-byte field.
    /// Its Protobuf tags fit in one byte, as do its length prefixes except that of the whole fork, which takes two.
    /// Each point varint can take ten bytes.
    pub(crate) const MAX_CANONICAL_BYTES: usize = {
        let database = 2 + 16;
        let point = database + (1 + 10) + (1 + 10) + (2 + 32);
        let loss = database + 2 + point;
        let terms = 2 * (2 + 32);
        let fork = database + 2 + loss + terms;
        1 + 2 + fork
    };
}

impl Schema for Birth {
    const NAME: &'static str = BIRTH_NAME;
    const ID: SchemaId = BIRTH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.canonical_bytes())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_canonical_bytes(bytes)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn own_history() -> Anomaly {
    invalid("A fork cannot continue its own history")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unfit_import() -> Anomaly {
    invalid("An imported genesis requires its root and a nonempty predecessor cut")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unknown_lineage_policy() -> Anomaly {
    invalid("The birth names an unknown lineage policy")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unset_statement() -> Anomaly {
    invalid("A birth requires its 32-byte statement, not all zero")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unread_birth(error: rtdb_value::proto_field::FieldError) -> Anomaly {
    invalid(format!("A birth does not decode: {error}"))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_BIRTH, message)
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use rtdb_value::{coord::{Cut, TimedCut, WriterEpoch}, timestamp::Timestamp};

    use super::*;
    use crate::proto;

    impl From<Birth> for proto::Birth {
        fn from(birth: Birth) -> Self {
            use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
            let origin = match birth {
                Birth::Created { database, writer_epoch, lineage_policy, terms } => Origin::Created(proto::Created {
                    database: Some(database.0.to_vec()),
                    writer_epoch: Some(writer_epoch.0),
                    lineage_policy: Some(match lineage_policy {
                        LineagePolicy::Mutable => proto::LineagePolicy::Mutable,
                        LineagePolicy::Immutable => proto::LineagePolicy::Immutable,
                    }.into()),
                    statement: Some(terms.statement.bytes().to_vec()),
                    audience: Some(terms.audience.bytes().to_vec()),
                }),
                Birth::Forked(fork) => {
                    let origin = match fork.origin() {
                        ForkOrigin::Branch { from } => Fork::Branch(from.into()),
                        ForkOrigin::SucceedsLoss { lost, start } => {
                            let start = match start {
                                LossStart::Empty => Start::Empty(proto::Empty {}),
                                LossStart::At(point) => Start::At(point.into()),
                            };
                            Fork::SucceedsLoss(proto::SucceedsLoss {
                                lost: Some(lost.0.to_vec()), start: Some(start),
                                imported_root: fork.imported_root().map(|root| root.to_vec()),
                            })
                        }
                    };
                    Origin::Forked(proto::Forked {
                        child: Some(fork.child().0.to_vec()), origin: Some(origin),
                        statement: Some(fork.terms().statement.bytes().to_vec()),
                        audience: Some(fork.terms().audience.bytes().to_vec()),
                    })
                }
            };
            Self { origin: Some(origin) }
        }
    }

    impl From<ForkPoint> for proto::ForkPoint {
        fn from(point: ForkPoint) -> Self {
            Self {
                database: Some(point.cut.basis.database.0.to_vec()),
                version: Some(point.cut.basis.version.0),
                system_time: Some(point.cut.system_time.0),
                filter: point.filter.map(|filter| filter.0.to_vec()),
            }
        }
    }

    fn terms() -> BirthTerms {
        BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) }
    }

    #[test]
    fn inheritance_needs_the_selection_and_the_signed_commitment() {
        let rows = |family: &[u8]| ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), family).unwrap();
        let proof = ForkBirthProof::new(rows(b"orders/"), [1; 32]);
        let bytes = proof.canonical_filter().unwrap();
        let signed = proof.digest().unwrap();
        let admit = |filter: Option<&ForkScopeFilter>, digest, salt| ForkBirthProof::admit_inheritance(filter, digest, &bytes, salt);
        assert_eq!(admit(Some(proof.filter()), Some(signed), [1; 32]).unwrap(), signed);
        assert!(admit(Some(&rows(b"other/")), Some(signed), [1; 32]).is_err());
        assert!(admit(None, Some(signed), [1; 32]).is_err());
        assert!(admit(Some(proof.filter()), None, [1; 32]).is_err());
        assert!(admit(Some(proof.filter()), Some(signed), [2; 32]).is_err());
    }

    #[test]
    fn fork_genesis_decodes_only_its_catalog_and_the_signed_filter_opening() {
        let salt = fork_filter_salt(&[1; 32]);
        let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let opening = ForkBirthProof::new(filter, salt);
        let digest = FilterDigest(fork_filter_digest(&salt, opening.filter()).unwrap());
        let cut = TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) };
        let filtered = ForkedBirth::new(DatabaseId([3; 16]), ForkOrigin::Branch {
            from: ForkPoint { cut, filter: Some(digest) },
        }, terms()).unwrap();
        let unfiltered = ForkedBirth::new(DatabaseId([3; 16]), ForkOrigin::Branch {
            from: ForkPoint { cut, filter: None },
        }, terms()).unwrap();
        let catalog = ForkCatalog { through: Lsn(5), root: [4; 32], cap_time: Some(10) };
        let (fork, entry) = ForkGenesis::encode(filtered, catalog, Some(&opening)).unwrap();
        let decoded = Entry::try_decode(&entry.encode().unwrap()).unwrap();
        assert_eq!(ForkGenesis::decode(filtered, &decoded).unwrap(), (fork, Some(opening.clone())));
        assert!(ForkGenesis::decode(unfiltered, &decoded).is_err());
        let (_, empty_filter) = ForkGenesis::encode(unfiltered, catalog, None).unwrap();
        assert!(ForkGenesis::decode(filtered, &empty_filter).is_err());
        let mut sections = entry.sections().to_vec();
        sections.push(Framed::encode(&Birth::Forked(filtered)).unwrap());
        assert!(ForkGenesis::decode(filtered, &Entry::new(sections).unwrap()).is_err());
        let wrong_salt = ForkBirthProof::new(opening.filter().clone(), [2; 32]);
        assert!(ForkGenesis::encode(filtered, catalog, Some(&wrong_salt)).is_err());
        let wrong_cut = ForkCatalog { cap_time: Some(11), ..catalog };
        assert!(ForkGenesis::encode(filtered, wrong_cut, Some(&opening)).is_err());
        let missing_salt = proto::ForkFilterOpening { salt: None, filter: Some(opening.canonical_filter().unwrap()) };
        assert!(ForkBirthProof::try_decode(&missing_salt.encode_to_vec()).is_err());
    }

    /// Prost writes the same bytes, so it stays the independent reading of the `.proto` files.
    #[test]
    fn the_fork_records_are_the_protobuf_messages() {
        fn same<T: Schema + PartialEq + std::fmt::Debug>(value: T, message: impl Message) {
            let bytes = message.encode_to_vec();
            assert_eq!(value.encode().unwrap(), bytes);
            assert_eq!(T::try_decode(&bytes).unwrap(), value);
        }
        for cap_time in [None, Some(0), Some(-1), Some(i64::MIN), Some(i64::MAX)] {
            for through in [0, 127, 128, u64::MAX] {
                same(
                    ForkCatalog { through: Lsn(through), root: [4; 32], cap_time },
                    proto::ForkCatalog { through: Some(through), root: Some(vec![4; 32]), cap_time },
                );
            }
        }
        let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let clear = filter.split_bytes().unwrap();
        same(ForkBirthProof::new(filter, [5; 32]), proto::ForkFilterOpening { salt: Some(vec![5; 32]), filter: Some(clear) });
        same(
            ForkPinned::new(DatabaseId([6; 16]), Lsn(300), [7; 32]),
            proto::ForkPinned { child: Some(vec![6; 16]), at: Some(300), root: Some(vec![7; 32]) },
        );
        same(ForkReleased { child: DatabaseId([8; 16]) }, proto::ForkReleased { child: Some(vec![8; 16]) });
        same(ForkMaterialized { at: Version(0) }, proto::ForkMaterialized { at: Some(0) });
    }

    #[test]
    fn a_fork_record_has_one_encoding() {
        let refused = |bytes: &[u8]| ForkPinned::try_decode(bytes).unwrap_err().code == crate::errors::INVALID_BIRTH;
        let pin = |child: &[u8], at, root: &[u8]| {
            proto::ForkPinned { child: Some(child.to_vec()), at, root: Some(root.to_vec()) }.encode_to_vec()
        };
        let good = pin(&[6; 16], Some(1), &[7; 32]);
        assert!(ForkPinned::try_decode(&good).is_ok());
        for cut in 0..good.len() {
            assert!(refused(&good[..cut]), "cut {cut}");
        }
        assert!(refused(&pin(&[6; 15], Some(1), &[7; 32])));
        assert!(refused(&pin(&[6; 16], None, &[7; 32])));
        assert!(refused(&pin(&[6; 16], Some(1), &[7; 33])));
        // Protobuf reads these three as the same pin: an unknown field, a repeated field and a padded number.
        assert!(refused(&[&good[..], &[32, 0]].concat()));
        assert!(refused(&[&good[..], &[16, 1]].concat()));
        assert!(refused(&[&good[..18], &[16, 129, 0], &good[20..]].concat()));
        let child = &good[..18];
        assert!(refused(&[&good[18..20], child, &good[20..]].concat()));
    }

    #[test]
    fn birth_codec_preserves_branch_time_filter_and_loss_start() {
        let child = DatabaseId([1; 16]);
        let lost = DatabaseId([2; 16]);
        let point = ForkPoint {
            cut: TimedCut { basis: Cut::new([3; 16], 42), system_time: Timestamp(-7) },
            filter: Some(FilterDigest([4; 32])),
        };
        let births = [
            Birth::Created { database: child, writer_epoch: WriterEpoch(5), lineage_policy: LineagePolicy::Immutable, terms: terms() },
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::Branch { from: point }, terms()).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::Empty }, terms()).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) }, terms()).unwrap()),
        ];
        for birth in births {
            let encoded = birth.encode().unwrap();
            assert_eq!(encoded, proto::Birth::from(birth).encode_to_vec());
            assert!(encoded.len() >= Birth::MIN_CANONICAL_BYTES);
            for cut in 0..encoded.len() { assert!(Birth::try_decode(&encoded[..cut]).is_err(), "cut {cut}"); }
            // Protobuf reads both as the same birth: an unknown field and a field twice.
            assert!(Birth::try_decode(&[&encoded[..], &[120, 1]].concat()).is_err());
            assert!(Birth::try_decode(&[&encoded[..], &encoded[..]].concat()).is_err());
            assert_eq!(Birth::try_decode(&encoded).unwrap(), birth);
        }
        for refused in [None, Some(Vec::new()), Some(vec![0; 32]), Some(vec![1; 31]), Some(vec![1; 33])] {
            let mut created = proto::Birth::from(births[0]);
            let Some(proto::birth::Origin::Created(fields)) = &mut created.origin else { unreachable!() };
            fields.statement = refused.clone();
            assert!(Birth::try_decode(&created.encode_to_vec()).is_err());
            let mut forked = proto::Birth::from(births[1]);
            let Some(proto::birth::Origin::Forked(fields)) = &mut forked.origin else { unreachable!() };
            fields.statement = refused;
            assert!(Birth::try_decode(&forked.encode_to_vec()).is_err());
        }
        for refused in [None, Some(Vec::new()), Some(vec![1; 31]), Some(vec![1; 33])] {
            let mut created = proto::Birth::from(births[0]);
            let Some(proto::birth::Origin::Created(fields)) = &mut created.origin else { unreachable!() };
            fields.audience = refused.clone();
            assert!(Birth::try_decode(&created.encode_to_vec()).is_err());
            let mut forked = proto::Birth::from(births[1]);
            let Some(proto::birth::Origin::Forked(fields)) = &mut forked.origin else { unreachable!() };
            fields.audience = refused;
            assert!(Birth::try_decode(&forked.encode_to_vec()).is_err());
        }
        assert!(births.iter().all(|birth| birth.terms() == terms()));
        let shortest = Birth::Created { database: child, writer_epoch: WriterEpoch(1), lineage_policy: LineagePolicy::Mutable, terms: terms() };
        assert_eq!(shortest.canonical_bytes().len(), Birth::MIN_CANONICAL_BYTES);
    }

    #[test]
    fn imported_genesis_commits_the_root_and_refuses_empty_or_filtered_history() {
        let child = DatabaseId([1; 16]);
        let lost = DatabaseId([2; 16]);
        let mut point = ForkPoint { cut: TimedCut { basis: Cut::new(lost.0, 4), system_time: Timestamp(10) }, filter: None };
        let birth = |root| Birth::Forked(ForkedBirth::imported(child, lost, point, root, terms()).unwrap());
        let bytes = birth([3; 32]).canonical_bytes();
        assert_eq!(bytes, proto::Birth::from(birth([3; 32])).encode_to_vec());
        assert_eq!(Birth::try_decode(&bytes).unwrap(), birth([3; 32]));
        assert_ne!(bytes, birth([4; 32]).canonical_bytes());
        let signed = birth([3; 32]).forked().unwrap();
        let imported = signed.import_cut().unwrap();
        assert!(imported.agrees([3; 32], child.0, lost.0, 4, 10));
        assert!(!imported.agrees([3; 32], child.0, lost.0, 4, 11));
        assert_eq!(signed.child(), child);
        assert_eq!(signed.origin(), ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) });
        assert_eq!(signed.imported_root(), Some([3; 32]));
        assert!(ForkedBirth::new(child, signed.origin(), terms()).unwrap().import_cut().is_none());
        assert!(ForkedBirth::imported(child, lost, point, [0; 32], terms()).is_err());
        assert!(ForkedBirth::imported(lost, lost, point, [3; 32], terms()).is_err());
        assert!(ForkedBirth::imported(child, DatabaseId([4; 16]), point, [3; 32], terms()).is_err());
        let aligned = crate::frame_header::FrameCoordinates::aligned_at(logkeeper_contract::Lsn(0), point.cut.basis.version()).unwrap();
        assert_eq!(signed.open_import(1, aligned), Some(imported));
        assert!(signed.open_import(2, aligned).is_none());
        assert!(signed.open_import(1, crate::frame_header::FrameCoordinates::default()).is_none());
        let mut wrong = aligned;
        wrong.ordinal = 1;
        assert!(signed.open_import(1, wrong).is_none());
        wrong = aligned;
        wrong.stream = crate::frame_header::FrameStream::Control;
        assert!(signed.open_import(1, wrong).is_none());
        assert!(!signed.opens_line(1, aligned), "an import is placed by its own root");
        for version in [i64::MAX as u64, (i64::MAX as u64) + 1, u64::MAX] {
            let mut last = point;
            last.cut.basis = Cut::new(lost.0, version);
            let signed = ForkedBirth::imported(child, lost, last, [3; 32], terms()).unwrap();
            let at_limit = crate::frame_header::FrameCoordinates::aligned(i64::MAX);
            assert_eq!(signed.open_import(1, at_limit).is_some(), version == i64::MAX as u64);
        }
        point.filter = Some(FilterDigest([5; 32]));
        assert!(ForkedBirth::imported(child, lost, point, [3; 32], terms()).is_err());
        point.filter = None;
        point.cut.basis = Cut::new(lost.0, 0);
        assert!(ForkedBirth::imported(child, lost, point, [3; 32], terms()).is_err());
    }

    #[test]
    fn an_ordinary_child_opens_its_own_log_above_the_versions_it_inherits() {
        use crate::frame_header::{FrameCoordinates, FrameStream};
        let (child, parent) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
        let from = ForkPoint { cut: TimedCut { basis: Cut::new(parent.0, 4), system_time: Timestamp(10) }, filter: None };
        let branch = ForkedBirth::new(child, ForkOrigin::Branch { from }, terms()).unwrap();
        for (offset, opens) in [(4, true), (9, true), (3, false), (0, false), (-1, false)] {
            assert_eq!(branch.opens_line(1, FrameCoordinates::aligned(offset)), opens, "{offset}");
        }
        assert!(!branch.opens_line(5, FrameCoordinates::aligned(4)), "the child's log begins at one");
        assert!(!branch.opens_line(1, FrameCoordinates { ordinal: 1, ..FrameCoordinates::aligned(4) }));
        assert!(!branch.opens_line(1, FrameCoordinates { stream: FrameStream::Control, ..FrameCoordinates::aligned(4) }));
        let empty = ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost: parent, start: LossStart::Empty }, terms()).unwrap();
        assert!(empty.opens_line(1, FrameCoordinates::default()));
        assert!(!empty.opens_line(1, FrameCoordinates::aligned(1)));
    }

    #[test]
    fn birth_decoder_refuses_a_self_successor_and_absent_start() {
        use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
        let loss = |lost, start| proto::Birth { origin: Some(Origin::Forked(proto::Forked {
            child: Some(vec![1; 16]), origin: Some(Fork::SucceedsLoss(proto::SucceedsLoss {
                lost: Some(vec![lost; 16]), start, imported_root: None,
            })),
            statement: Some(vec![0x5a; 32]), audience: Some(vec![0x5c; 32]),
        })) };
        let self_successor = loss(1, Some(Start::Empty(proto::Empty {})));
        let missing_start = loss(2, None);
        for record in [self_successor, missing_start] {
            assert_eq!(Birth::try_decode(&record.encode_to_vec()).unwrap_err().code.name, "rtdb.history/invalid-birth");
        }
    }

    #[test]
    fn lineage_section_codecs_round_trip_and_refuse_absent_fields() {
        let pin = ForkPinned::new(DatabaseId([7; 16]), Lsn(42), [9; 32]);
        let encoded = proto::ForkPinned { child: Some(vec![7; 16]), at: Some(42), root: Some(vec![9; 32]) }.encode_to_vec();
        assert_eq!(ForkPinned::try_decode(&encoded).unwrap(), pin);
        assert_eq!(pin.encode().unwrap(), encoded);
        assert!(ForkPinned::try_decode(&proto::ForkPinned { child: None, at: Some(1), root: Some(vec![0; 32]) }.encode_to_vec()).is_err());
        assert!(ForkPinned::try_decode(&proto::ForkPinned { child: Some(vec![0; 16]), at: None, root: Some(vec![0; 32]) }.encode_to_vec()).is_err());
        assert!(ForkPinned::try_decode(&proto::ForkPinned { child: Some(vec![0; 16]), at: Some(1), root: Some(vec![0; 31]) }.encode_to_vec()).is_err());

        let released = ForkReleased { child: DatabaseId([8; 16]) };
        assert_eq!(ForkReleased::try_decode(&released.encode().unwrap()).unwrap(), released);
        assert!(ForkReleased::try_decode(&proto::ForkReleased { child: None }.encode_to_vec()).is_err());

        let materialized = ForkMaterialized { at: Version(11) };
        assert_eq!(ForkMaterialized::try_decode(&materialized.encode().unwrap()).unwrap(), materialized);
        assert!(ForkMaterialized::try_decode(&proto::ForkMaterialized { at: None }.encode_to_vec()).is_err());
    }
}
