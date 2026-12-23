pub mod fork_pins;
mod fork_wire;
mod imported;
pub mod restore;
mod audience;
mod statement;

pub use imported::Imported;
pub use audience::Audience;
pub use statement::{AudienceDigest, BirthStatement, BirthTerms};
use crate::fork_filter::ForkFilter;
use fork_pins::PinnedRoot;
use fork_wire::{ForkCatalogRecord, ForkFilterOpeningRecord, ForkMaterializedRecord, ForkPinnedRecord, ForkReleasedRecord};
pub use restore::{KeptFork, RestoreCutProof, RestoreScopeChange, Restored, RestoredCutSeal, restore_cap_time_micros};

use prost::Message;
use sha2::{Digest, Sha256};
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_value::{
    coord::{Cut, DatabaseId, Lsn, TimedCut, Version, WriterEpoch},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use crate::{
    Entry, proto,
    schemas::{
        BIRTH_ID, BIRTH_NAME, FORK_CATALOG_ID, FORK_CATALOG_NAME, FORK_FILTER_OPENING_ID,
        FORK_FILTER_OPENING_NAME, FORK_MATERIALIZED_ID, FORK_MATERIALIZED_NAME, FORK_PINNED_ID,
        FORK_PINNED_NAME, FORK_RELEASED_ID, FORK_RELEASED_NAME,
    },
};

pub use crate::basis::interval::RestoreMark;

/// The class a database is created with, signed in its birth and fixed for its life.
///
/// A ledger database is never forked, restored, rewound or succeeded from surviving history.
/// Erasure, reads, writes and capability admission treat it as any other database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseClass {
    #[default]
    Data,
    Ledger,
}

/// Why a child database is born, chosen at its birth and fixed for its life.
///
/// It decides who owns the duties the parent had accepted at the cut. One database at most may own a duty that leads to
/// outside work, so a child takes the parent's duties only where it takes the parent's place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkPurpose {
    /// The child continues the database: every row deadline and reaction live at the cut is its own, under its own events.
    Continue,
    /// The child branches from the database, which keeps its duties: the child has no row deadline and no reaction until it
    /// writes one.
    Branch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Birth {
    Created { database: DatabaseId, writer_epoch: WriterEpoch, class: DatabaseClass, terms: BirthTerms },
    Forked(ForkedBirth),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkedBirth {
    start: ForkStart,
    terms: BirthTerms,
}

/// A checked import cannot acquire a second predecessor, lose its root,
/// or be combined with a branch, empty loss or filtered cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ForkStart {
    Ordinary { child: DatabaseId, origin: ForkOrigin },
    Imported(Imported),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ForkOrigin {
    Branch { from: ForkPoint },
    SucceedsLoss { lost: DatabaseId, start: LossStart },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LossStart {
    Empty,
    At(ForkPoint),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkPoint {
    pub cut: TimedCut,
    pub filter: Option<FilterDigest>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FilterDigest(pub [u8; 32]);

impl From<[u8; 32]> for FilterDigest {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

/// The clear filter and its derived opening salt for a signed fork point.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkFilterOpening {
    pub filter: ForkFilter,
    pub salt: [u8; 32],
}

impl ForkFilterOpening {
    pub fn verifies(&self, digest: FilterDigest) -> Result<bool> {
        Ok(digest == FilterDigest(fork_filter_digest(&self.salt, &self.filter)?))
    }
}

impl Schema for ForkFilterOpening {
    const NAME: &'static str = FORK_FILTER_OPENING_NAME;
    const ID: SchemaId = FORK_FILTER_OPENING_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(ForkFilterOpeningRecord { salt: self.salt, filter: &self.filter.split_bytes()? }.encode())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let opening = ForkFilterOpeningRecord::decode(bytes)
            .map_err(|error| invalid(format!("A fork-filter opening does not decode: {error}")))?;
        Ok(Self { salt: opening.salt, filter: ForkFilter::from_split_bytes(opening.filter)? })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkCatalog {
    pub through: Lsn,
    pub root: [u8; 32],
    pub cap_time: Option<i64>,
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

/// The signed origin and the catalog pinned by its genesis entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkGenesis {
    origin: ForkedBirth,
    catalog: ForkCatalog,
    point: ForkPoint,
}

impl ForkGenesis {
    pub fn origin(self) -> ForkedBirth { self.origin }

    pub fn catalog(self) -> ForkCatalog { self.catalog }

    pub fn parent(self) -> DatabaseId { self.point.cut.basis.database }

    pub fn selected_version(self) -> Version { self.point.cut.basis.version() }

    pub fn filter(self) -> Option<FilterDigest> { self.point.filter }

    pub fn encode(origin: ForkedBirth, catalog: ForkCatalog, opening: Option<&ForkFilterOpening>) -> Result<(Self, Entry)> {
        let genesis = Self::check(origin, catalog, opening)?;
        let mut sections = vec![Framed::encode(&catalog)?];
        if let Some(opening) = opening {
            sections.push(Framed::encode(opening)?);
        }
        Ok((genesis, Entry::new(sections)?))
    }

    pub fn decode(origin: ForkedBirth, body: &Entry) -> Result<(Self, Option<ForkFilterOpening>)> {
        let catalog = body.section(ForkCatalog::NAME).ok_or_else(|| invalid("A fork genesis requires its catalog"))?.decode()?;
        let opening: Option<ForkFilterOpening> = body.section(ForkFilterOpening::NAME).map(|section| section.decode()).transpose()?;
        if body.sections().len() != 1 + usize::from(opening.is_some()) {
            return Err(invalid("A fork genesis contains an unexpected section"));
        }
        let genesis = Self::check(origin, catalog, opening.as_ref())?;
        Ok((genesis, opening))
    }

    fn check(origin: ForkedBirth, catalog: ForkCatalog, opening: Option<&ForkFilterOpening>) -> Result<Self> {
        if origin.imported_root().is_some() {
            return Err(invalid("An imported genesis cannot carry a fork catalog"));
        }
        let point = origin.point().ok_or_else(|| invalid("A fork catalog requires a signed parent cut"))?;
        // The catalog's LSN addresses the image. Replay checks the selected version against the opened fold.
        if catalog.cap_time.is_some_and(|cap| Some(cap) != point.time_micros()) {
            return Err(invalid("The fork cut time disagrees with the pinned catalog cap"));
        }
        let opens_filter = match (point.filter, opening) {
            (None, None) => true,
            (Some(digest), Some(opening)) => opening.verifies(digest)?,
            _ => false,
        };
        if !opens_filter {
            return Err(invalid("The fork entry does not open its signed filter digest"));
        }
        Ok(Self { origin, catalog, point })
    }
}

pub fn fork_filter_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/fork-filter-salt/v1\0", &[record_salt])
}

pub fn fork_filter_digest(salt_f: &[u8; 32], filter: &ForkFilter) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/fork-filter/v3\0", &[salt_f, &filter.split_bytes()?]))
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

impl ForkedBirth {
    pub fn new(child: DatabaseId, origin: ForkOrigin, terms: BirthTerms) -> Result<Self> {
        let parent = match origin {
            ForkOrigin::Branch { from } => from.cut.basis.database,
            ForkOrigin::SucceedsLoss { lost, .. } => lost,
        };
        if child == parent || origin.point().is_some_and(|point| point.cut.basis.database == child) {
            return Err(invalid("A fork cannot continue its own history"));
        }
        Ok(Self { start: ForkStart::Ordinary { child, origin }, terms })
    }

    pub fn imported(
        child: DatabaseId, lost: DatabaseId, point: ForkPoint, root: [u8; 32], terms: BirthTerms,
    ) -> Result<Self> {
        let cut = imported::checked(
            root, child.0, lost.0, point.cut.basis.database_id(), point.cut.basis.version.0,
            point.cut.system_time.0, point.filter.is_some(),
        ).map_err(|why| invalid(match why {
            imported::Invalid::Cut => "An imported genesis requires its root and a nonempty predecessor cut",
            imported::Invalid::SelfFork => "A fork cannot continue its own history",
        }))?;
        Ok(Self { start: ForkStart::Imported(cut), terms })
    }

    pub fn terms(self) -> BirthTerms { self.terms }

    pub fn import_cut(self) -> Option<Imported> {
        match self.start {
            ForkStart::Imported(cut) => Some(cut),
            ForkStart::Ordinary { .. } => None,
        }
    }

    /// Only catalog-free imports start at physical one with the surviving version as offset.
    pub fn open_import(self, position: u64, coordinates: crate::frame_header::FrameCoordinates) -> Option<Imported> {
        self.import_cut()?.placed(
            position, coordinates.stream == crate::frame_header::FrameStream::Home, coordinates.offset, coordinates.ordinal,
        )
    }

    pub fn imported_root(self) -> Option<[u8; 32]> {
        let (digest, ..) = self.import_cut()?.fields();
        Some(digest)
    }

    pub fn child(self) -> DatabaseId {
        match self.start {
            ForkStart::Ordinary { child, .. } => child,
            ForkStart::Imported(cut) => {
                let (_, child, ..) = cut.fields();
                DatabaseId(child)
            }
        }
    }

    pub fn origin(self) -> ForkOrigin {
        match self.start {
            ForkStart::Ordinary { origin, .. } => origin,
            ForkStart::Imported(cut) => {
                let (_, _, lost, version, time) = cut.fields();
                let cut = TimedCut { basis: Cut::new(lost, version), system_time: Timestamp(time) };
                ForkOrigin::SucceedsLoss {
                    lost: DatabaseId(lost), start: LossStart::At(ForkPoint { cut, filter: None }),
                }
            }
        }
    }

    pub fn point(self) -> Option<ForkPoint> { self.origin().point() }

    pub fn branch(self) -> Option<ForkPoint> {
        match self.origin() {
            ForkOrigin::Branch { from } => Some(from),
            ForkOrigin::SucceedsLoss { .. } => None,
        }
    }
}

impl Birth {
    /// Shortest canonical encoding of any valid `Birth` (`Created` with 16-byte database, small epoch, class and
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

    pub fn database(self) -> DatabaseId {
        match self {
            Self::Created { database, .. } => database,
            Self::Forked(fork) => fork.child(),
        }
    }

    pub fn created(self) -> Option<(DatabaseId, WriterEpoch)> {
        match self {
            Self::Created { database, writer_epoch, .. } => Some((database, writer_epoch)),
            Self::Forked(_) => None,
        }
    }

    /// The class this birth signs. No ledger is forked or succeeded, so a fork is always a data database.
    pub fn class(self) -> DatabaseClass {
        match self {
            Self::Created { class, .. } => class,
            Self::Forked(_) => DatabaseClass::Data,
        }
    }

    /// The statement and the audience digest this birth signs. No later operation changes either.
    pub fn terms(self) -> BirthTerms {
        match self {
            Self::Created { terms, .. } => terms,
            Self::Forked(fork) => fork.terms(),
        }
    }

    /// What the creator stated, which RTDB never interprets.
    pub fn statement(self) -> BirthStatement { self.terms().statement }

    /// The digest of whom the database admits ([`Audience::digest`]).
    pub fn audience(self) -> AudienceDigest { self.terms().audience }

    pub fn forked(self) -> Option<ForkedBirth> {
        match self {
            Self::Created { .. } => None,
            Self::Forked(fork) => Some(fork),
        }
    }

    pub fn filter_digest(self) -> Option<FilterDigest> {
        self.forked().and_then(ForkedBirth::point).and_then(|point| point.filter)
    }

    pub fn canonical_bytes(self) -> Vec<u8> {
        proto::Birth::from(self).encode_to_vec()
    }

    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self> {
        let birth: Self = proto::Birth::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()?;
        if birth.canonical_bytes() != bytes {
            return Err(invalid("Birth has a noncanonical encoding"));
        }
        Ok(birth)
    }
}

impl ForkPoint {
    pub fn time_micros(self) -> Option<i64> {
        (self.cut.system_time != Timestamp::MIN).then_some(self.cut.system_time.0)
    }
}

impl ForkOrigin {
    pub fn point(self) -> Option<ForkPoint> {
        match self {
            Self::Branch { from } | Self::SucceedsLoss { start: LossStart::At(from), .. } => Some(from),
            Self::SucceedsLoss { start: LossStart::Empty, .. } => None,
        }
    }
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

impl From<Birth> for proto::Birth {
    fn from(birth: Birth) -> Self {
        use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
        let origin = match birth {
            Birth::Created { database, writer_epoch, class, terms } => Origin::Created(proto::Created {
                database: Some(database.0.to_vec()),
                writer_epoch: Some(writer_epoch.0),
                class: Some(match class {
                    DatabaseClass::Data => proto::DatabaseClass::Data,
                    DatabaseClass::Ledger => proto::DatabaseClass::Ledger,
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

impl TryFrom<proto::Birth> for Birth {
    type Error = Anomaly;

    fn try_from(record: proto::Birth) -> Result<Self> {
        use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
        match record.origin.ok_or_else(|| invalid("Birth origin is absent"))? {
            Origin::Created(created) => Ok(Self::Created {
                database: database(created.database)?,
                writer_epoch: WriterEpoch(created.writer_epoch.ok_or_else(|| invalid("Writer epoch is absent"))?),
                class: match created.class.map(proto::DatabaseClass::try_from) {
                    Some(Ok(proto::DatabaseClass::Data)) => DatabaseClass::Data,
                    Some(Ok(proto::DatabaseClass::Ledger)) => DatabaseClass::Ledger,
                    Some(Err(_)) => return Err(invalid("The birth names an unknown database class")),
                    None => return Err(invalid("The birth's database class is absent")),
                },
                terms: terms(created.statement, created.audience)?,
            }),
            Origin::Forked(fork) => {
                let terms = terms(fork.statement, fork.audience)?;
                let origin = match fork.origin.ok_or_else(|| invalid("Fork origin is absent"))? {
                    Fork::Branch(point) => ForkOrigin::Branch { from: point.try_into()? },
                    Fork::SucceedsLoss(loss) => {
                        let start = match loss.start.ok_or_else(|| invalid("Durable start is absent"))? {
                            Start::Empty(_) => LossStart::Empty,
                            Start::At(point) => LossStart::At(point.try_into()?),
                        };
                        let lost = database(loss.lost)?;
                        if let Some(bytes) = loss.imported_root {
                            let LossStart::At(point) = start else { return Err(invalid("Empty loss has no imported root")); };
                            let root = bytes.try_into().map_err(|_| invalid("Invalid imported root digest"))?;
                            return Ok(Self::Forked(ForkedBirth::imported(database(fork.child)?, lost, point, root, terms)?));
                        }
                        ForkOrigin::SucceedsLoss { lost, start }
                    }
                };
                Ok(Self::Forked(ForkedBirth::new(database(fork.child)?, origin, terms)?))
            }
        }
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

impl TryFrom<proto::ForkPoint> for ForkPoint {
    type Error = Anomaly;

    fn try_from(point: proto::ForkPoint) -> Result<Self> {
        let basis = Cut {
            database: database(point.database)?,
            version: Version(point.version.ok_or_else(|| invalid("Fork version is absent"))?),
        };
        let system_time = Timestamp(point.system_time.ok_or_else(|| invalid("Fork system time is absent"))?);
        let filter = point.filter.map(|bytes| {
            bytes.try_into().map(FilterDigest).map_err(|_| invalid("Filter digest must contain 32 bytes"))
        }).transpose()?;
        Ok(Self { cut: TimedCut { basis, system_time }, filter })
    }
}

fn database(bytes: Option<Vec<u8>>) -> Result<DatabaseId> {
    bytes.and_then(|bytes| bytes.try_into().ok()).map(DatabaseId)
        .ok_or_else(|| invalid("Database identifier must contain 16 bytes"))
}

fn terms(statement: Option<Vec<u8>>, audience: Option<Vec<u8>>) -> Result<BirthTerms> {
    Ok(BirthTerms {
        statement: statement.and_then(|bytes| BirthStatement::from_slice(&bytes))
            .ok_or_else(|| invalid("A birth requires its 32-byte statement, not all zero"))?,
        audience: audience.and_then(|bytes| bytes.try_into().ok()).map(AudienceDigest::new)
            .ok_or_else(|| invalid("A birth requires the 32-byte digest of its audience"))?,
    })
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_BIRTH, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms() -> BirthTerms {
        BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) }
    }

    #[test]
    fn fork_genesis_decodes_only_its_catalog_and_the_signed_filter_opening() {
        let salt = fork_filter_salt(&[1; 32]);
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let opening = ForkFilterOpening { filter, salt };
        let digest = FilterDigest(fork_filter_digest(&salt, &opening.filter).unwrap());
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
        let wrong_salt = ForkFilterOpening { salt: [2; 32], ..opening.clone() };
        assert!(ForkGenesis::encode(filtered, catalog, Some(&wrong_salt)).is_err());
        let wrong_cut = ForkCatalog { cap_time: Some(11), ..catalog };
        assert!(ForkGenesis::encode(filtered, wrong_cut, Some(&opening)).is_err());
        let missing_salt = proto::ForkFilterOpening { salt: None, filter: Some(opening.filter.split_bytes().unwrap()) };
        assert!(ForkFilterOpening::try_decode(&missing_salt.encode_to_vec()).is_err());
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
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let clear = filter.split_bytes().unwrap();
        same(ForkFilterOpening { filter, salt: [5; 32] }, proto::ForkFilterOpening { salt: Some(vec![5; 32]), filter: Some(clear) });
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
            Birth::Created { database: child, writer_epoch: WriterEpoch(5), class: DatabaseClass::Ledger, terms: terms() },
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::Branch { from: point }, terms()).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::Empty }, terms()).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) }, terms()).unwrap()),
        ];
        for birth in births {
            let encoded = birth.encode().unwrap();
            assert!(encoded.len() >= Birth::MIN_CANONICAL_BYTES);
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
        let shortest = Birth::Created { database: child, writer_epoch: WriterEpoch(1), class: DatabaseClass::Data, terms: terms() };
        assert_eq!(shortest.canonical_bytes().len(), Birth::MIN_CANONICAL_BYTES);
    }

    #[test]
    fn imported_genesis_commits_the_root_and_refuses_empty_or_filtered_history() {
        let child = DatabaseId([1; 16]);
        let lost = DatabaseId([2; 16]);
        let mut point = ForkPoint { cut: TimedCut { basis: Cut::new(lost.0, 4), system_time: Timestamp(10) }, filter: None };
        let birth = |root| Birth::Forked(ForkedBirth::imported(child, lost, point, root, terms()).unwrap());
        let bytes = birth([3; 32]).canonical_bytes();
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
