pub mod fork_pins;

use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use rtdb_format::schema::{Schema, SchemaId};
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut, Version, WriterEpoch},
    error::{Anomaly, Result},
    lineage::ForkFilter,
    timestamp::Timestamp,
};

use crate::{proto, schemas::{BIRTH_ID, BIRTH_NAME}};

/// What a change feed reports of a restore it reads across: the batch at `position` at system time `cap` it went back
/// to, and the position `at` of its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMark {
    pub position: u64,
    pub cap: Timestamp,
    pub at: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Birth {
    Created { database: DatabaseId, writer_epoch: WriterEpoch },
    Forked(ForkedBirth),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkedBirth {
    child: DatabaseId,
    origin: ForkOrigin,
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
pub struct ForkFilterOpening {
    pub filter: ForkFilter,
    pub salt: [u8; 32],
}

impl ForkFilterOpening {
    pub fn verifies(&self, digest: FilterDigest) -> Result<bool> {
        Ok(digest == FilterDigest(fork_filter_digest(&self.salt, &self.filter)?))
    }
}

pub fn fork_filter_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/fork-filter-salt/v1\0", &[record_salt])
}

pub fn fork_filter_digest(salt_f: &[u8; 32], filter: &ForkFilter) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/fork-filter/v2\0", &[salt_f, &filter.split_bytes()?]))
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

impl ForkedBirth {
    pub fn new(child: DatabaseId, origin: ForkOrigin) -> Result<Self> {
        let parent = match origin {
            ForkOrigin::Branch { from } => from.cut.basis.database,
            ForkOrigin::SucceedsLoss { lost, .. } => lost,
        };
        if child == parent || origin.point().is_some_and(|point| point.cut.basis.database == child) {
            return Err(invalid("A fork cannot continue its own history"));
        }
        Ok(Self { child, origin })
    }

    pub fn child(self) -> DatabaseId { self.child }

    pub fn origin(self) -> ForkOrigin { self.origin }

    pub fn point(self) -> Option<ForkPoint> { self.origin.point() }

    pub fn branch(self) -> Option<ForkPoint> {
        match self.origin {
            ForkOrigin::Branch { from } => Some(from),
            ForkOrigin::SucceedsLoss { .. } => None,
        }
    }
}

impl Birth {
    pub fn database(self) -> DatabaseId {
        match self {
            Self::Created { database, .. } => database,
            Self::Forked(fork) => fork.child,
        }
    }

    pub fn created(self) -> Option<(DatabaseId, WriterEpoch)> {
        match self {
            Self::Created { database, writer_epoch } => Some((database, writer_epoch)),
            Self::Forked(_) => None,
        }
    }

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
            Birth::Created { database, writer_epoch } => Origin::Created(proto::Created {
                database: Some(database.0.to_vec()),
                writer_epoch: Some(writer_epoch.0),
            }),
            Birth::Forked(fork) => {
                let origin = match fork.origin {
                    ForkOrigin::Branch { from } => Fork::Branch(from.into()),
                    ForkOrigin::SucceedsLoss { lost, start } => {
                        let start = match start {
                            LossStart::Empty => Start::Empty(proto::Empty {}),
                            LossStart::At(point) => Start::At(point.into()),
                        };
                        Fork::SucceedsLoss(proto::SucceedsLoss {
                            lost: Some(lost.0.to_vec()), start: Some(start),
                        })
                    }
                };
                Origin::Forked(proto::Forked { child: Some(fork.child.0.to_vec()), origin: Some(origin) })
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
            }),
            Origin::Forked(fork) => {
                let origin = match fork.origin.ok_or_else(|| invalid("Fork origin is absent"))? {
                    Fork::Branch(point) => ForkOrigin::Branch { from: point.try_into()? },
                    Fork::SucceedsLoss(loss) => {
                        let start = match loss.start.ok_or_else(|| invalid("Durable start is absent"))? {
                            Start::Empty(_) => LossStart::Empty,
                            Start::At(point) => LossStart::At(point.try_into()?),
                        };
                        ForkOrigin::SucceedsLoss { lost: database(loss.lost)?, start }
                    }
                };
                Ok(Self::Forked(ForkedBirth::new(database(fork.child)?, origin)?))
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

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.history/invalid-birth", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn birth_codec_preserves_branch_time_filter_and_loss_start() {
        let child = DatabaseId([1; 16]);
        let lost = DatabaseId([2; 16]);
        let point = ForkPoint {
            cut: TimedCut { basis: Cut::new([3; 16], 42), system_time: Timestamp(-7) },
            filter: Some(FilterDigest([4; 32])),
        };
        let births = [
            Birth::Created { database: child, writer_epoch: WriterEpoch(5) },
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::Branch { from: point }).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::Empty }).unwrap()),
            Birth::Forked(ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) }).unwrap()),
        ];
        for birth in births {
            assert_eq!(Birth::try_decode(&birth.encode().unwrap()).unwrap(), birth);
        }
    }

    #[test]
    fn birth_decoder_refuses_a_self_successor_and_absent_start() {
        use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
        let loss = |lost, start| proto::Birth { origin: Some(Origin::Forked(proto::Forked {
            child: Some(vec![1; 16]), origin: Some(Fork::SucceedsLoss(proto::SucceedsLoss {
                lost: Some(vec![lost; 16]), start,
            })),
        })) };
        let self_successor = loss(1, Some(Start::Empty(proto::Empty {})));
        let missing_start = loss(2, None);
        for record in [self_successor, missing_start] {
            assert_eq!(Birth::try_decode(&record.encode_to_vec()).unwrap_err().code, "rtdb.history/invalid-birth");
        }
    }
}
