use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_reclaim::{
    AllocationRecord, AllocationStatus, Cuts, Digest, Edge, EdgeSet, Epoch, Incarnation, Name,
    Owner, Position, Reason, Root, RootId, Scope, SourcePosition, Src, State, StateImage, Target,
};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    database: u128,
    epoch: Option<Epoch>,
    head: Position,
    trim_floor: Position,
    source_floors: Vec<(Source, (i64, u64))>,
    allocations: Vec<(ObjectName, Allocation)>,
    roots: Vec<(u128, RootRecord)>,
    ended: Vec<(RootOwner, EndReason)>,
    clips: Vec<(Position, EndReason)>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Source,
    External(u128),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ObjectName {
    Object(u128, u64),
    Position(Position),
    Source(Source, i64, u64),
    Cut(Position),
    Key(u128, u64),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RootOwner {
    Session(u128),
    Hold(u128),
    Fork(u128),
    Recovery(u128),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum EndReason {
    Released,
    SessionExpired,
    HoldExpired,
    Erased(Position),
    Disposed,
    Floor,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Allocation {
    producer: u128,
    digest: Option<Digest>,
    edges: RecordedEdges,
    status: Status,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RecordedEdges {
    Known(Vec<(ObjectName, Digest)>),
    Names(Vec<ObjectName>),
    Producer(u128),
    Database,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Allocated,
    Released,
    Granted,
    Settled,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootRecord {
    owner: RootOwner,
    names: Vec<ObjectName>,
    cuts: Option<(Position, Option<Position>)>,
    from: Option<Position>,
    released: Option<EndReason>,
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-ledger-image", error.to_string())
}

fn unique_map<K: Ord, V>(
    entries: impl IntoIterator<Item = Result<(K, V)>>,
) -> Result<BTreeMap<K, V>> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let (key, value) = entry?;
        if map.insert(key, value).is_some() {
            return Err(invalid("The ledger image contains a repeated map key"));
        }
    }
    Ok(map)
}

fn unique_names(names: Vec<ObjectName>) -> Result<BTreeSet<Name>> {
    let count = names.len();
    let names = names.into_iter().map(Name::from).collect::<BTreeSet<_>>();
    if names.len() != count {
        return Err(invalid("The ledger image contains a repeated name"));
    }
    Ok(names)
}

pub(super) fn encode(state: &State) -> Result<Bytes> {
    let image = Image::from(state.to_image());
    Ok(serde_json::to_vec(&image).map_err(invalid)?.into())
}

pub(super) fn decode(database: Incarnation, bytes: &[u8]) -> Result<State> {
    let image: Image = serde_json::from_slice(bytes).map_err(invalid)?;
    State::restore(database, image.try_into()?)
        .map_err(|error| invalid(format!("Invalid durable ledger state: {error:?}")))
}

impl From<StateImage> for Image {
    fn from(image: StateImage) -> Self {
        Self {
            database: image.database.0,
            epoch: image.epoch,
            head: image.head,
            trim_floor: image.trim_floor,
            source_floors: image
                .source_floors
                .into_iter()
                .map(|(name, position)| (name.into(), position.parts()))
                .collect(),
            allocations: image
                .allocations
                .into_iter()
                .map(|(name, allocation)| (name.into(), allocation.into()))
                .collect(),
            roots: image
                .roots
                .into_iter()
                .map(|(id, root)| (id.0, root.into()))
                .collect(),
            ended: image
                .ended
                .into_iter()
                .map(|(owner, reason)| (owner.into(), reason.into()))
                .collect(),
            clips: image
                .clips
                .into_iter()
                .map(|(position, reason)| (position, reason.into()))
                .collect(),
        }
    }
}

impl TryFrom<Image> for StateImage {
    type Error = Anomaly;

    fn try_from(image: Image) -> Result<Self> {
        Ok(Self {
            database: Incarnation(image.database),
            epoch: image.epoch,
            head: image.head,
            trim_floor: image.trim_floor,
            source_floors: unique_map(image.source_floors.into_iter().map(
                |(name, (time, ordinal))| {
                    Ok((name.into(), SourcePosition::from_parts(time, ordinal)))
                },
            ))?,
            allocations: unique_map(
                image
                    .allocations
                    .into_iter()
                    .map(|(name, allocation)| Ok((name.into(), allocation.try_into()?))),
            )?,
            roots: unique_map(
                image
                    .roots
                    .into_iter()
                    .map(|(id, root)| Ok((RootId(id), root.try_into()?))),
            )?,
            ended: unique_map(
                image
                    .ended
                    .into_iter()
                    .map(|(owner, reason)| Ok((owner.into(), reason.into()))),
            )?,
            clips: unique_map(
                image
                    .clips
                    .into_iter()
                    .map(|(position, reason)| Ok((position, reason.into()))),
            )?,
        })
    }
}

impl From<Src> for Source {
    fn from(source: Src) -> Self {
        match source {
            Src::Source => Self::Source,
            Src::External(id) => Self::External(id),
        }
    }
}

impl From<Source> for Src {
    fn from(source: Source) -> Self {
        match source {
            Source::Source => Self::Source,
            Source::External(id) => Self::External(id),
        }
    }
}

impl From<Name> for ObjectName {
    fn from(name: Name) -> Self {
        match name {
            Name::Obj(producer, sequence) => Self::Object(producer.0, sequence),
            Name::Pos(position) => Self::Position(position),
            Name::Src(source, position) => {
                let (time, ordinal) = position.parts();
                Self::Source(source.into(), time, ordinal)
            }
            Name::Cut(position) => Self::Cut(position),
            Name::Key(domain, generation) => Self::Key(domain.0, generation),
        }
    }
}

impl From<ObjectName> for Name {
    fn from(name: ObjectName) -> Self {
        match name {
            ObjectName::Object(producer, sequence) => Self::Obj(Incarnation(producer), sequence),
            ObjectName::Position(position) => Self::Pos(position),
            ObjectName::Source(source, time, ordinal) => {
                Self::Src(source.into(), SourcePosition::from_parts(time, ordinal))
            }
            ObjectName::Cut(position) => Self::Cut(position),
            ObjectName::Key(domain, generation) => Self::Key(Incarnation(domain), generation),
        }
    }
}

impl From<Owner> for RootOwner {
    fn from(owner: Owner) -> Self {
        match owner {
            Owner::Session(id) => Self::Session(id.0),
            Owner::Hold(id) => Self::Hold(id),
            Owner::Fork(id) => Self::Fork(id.0),
            Owner::Recovery(id) => Self::Recovery(id),
        }
    }
}

impl From<RootOwner> for Owner {
    fn from(owner: RootOwner) -> Self {
        match owner {
            RootOwner::Session(id) => Self::Session(Incarnation(id)),
            RootOwner::Hold(id) => Self::Hold(id),
            RootOwner::Fork(id) => Self::Fork(Incarnation(id)),
            RootOwner::Recovery(id) => Self::Recovery(id),
        }
    }
}

impl From<Reason> for EndReason {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::Released => Self::Released,
            Reason::SessionExpired => Self::SessionExpired,
            Reason::HoldExpired => Self::HoldExpired,
            Reason::Erased(position) => Self::Erased(position),
            Reason::Disposed => Self::Disposed,
            Reason::Floor => Self::Floor,
        }
    }
}

impl From<EndReason> for Reason {
    fn from(reason: EndReason) -> Self {
        match reason {
            EndReason::Released => Self::Released,
            EndReason::SessionExpired => Self::SessionExpired,
            EndReason::HoldExpired => Self::HoldExpired,
            EndReason::Erased(position) => Self::Erased(position),
            EndReason::Disposed => Self::Disposed,
            EndReason::Floor => Self::Floor,
        }
    }
}

impl From<AllocationRecord> for Allocation {
    fn from(record: AllocationRecord) -> Self {
        let edges = match record.edges {
            EdgeSet::Known(edges) => RecordedEdges::Known(
                edges
                    .into_iter()
                    .map(|edge| (edge.name.into(), edge.digest))
                    .collect(),
            ),
            EdgeSet::Unknown(Scope::Names(names)) => {
                RecordedEdges::Names(names.into_iter().map(Into::into).collect())
            }
            EdgeSet::Unknown(Scope::Producer(producer)) => RecordedEdges::Producer(producer.0),
            EdgeSet::Unknown(Scope::Database) => RecordedEdges::Database,
        };
        let status = match record.status {
            AllocationStatus::Allocated => Status::Allocated,
            AllocationStatus::Released => Status::Released,
            AllocationStatus::Granted => Status::Granted,
            AllocationStatus::Settled => Status::Settled,
        };
        Self {
            producer: record.producer.0,
            digest: record.digest,
            edges,
            status,
        }
    }
}

impl TryFrom<Allocation> for AllocationRecord {
    type Error = Anomaly;

    fn try_from(record: Allocation) -> Result<Self> {
        let edges = match record.edges {
            RecordedEdges::Known(edges) => EdgeSet::Known(
                edges
                    .into_iter()
                    .map(|(name, digest)| Edge {
                        name: name.into(),
                        digest,
                    })
                    .collect(),
            ),
            RecordedEdges::Names(names) => EdgeSet::Unknown(Scope::Names(unique_names(names)?)),
            RecordedEdges::Producer(producer) => {
                EdgeSet::Unknown(Scope::Producer(Incarnation(producer)))
            }
            RecordedEdges::Database => EdgeSet::Unknown(Scope::Database),
        };
        let status = match record.status {
            Status::Allocated => AllocationStatus::Allocated,
            Status::Released => AllocationStatus::Released,
            Status::Granted => AllocationStatus::Granted,
            Status::Settled => AllocationStatus::Settled,
        };
        Ok(Self {
            producer: Incarnation(record.producer),
            digest: record.digest,
            edges,
            status,
        })
    }
}

impl From<Root> for RootRecord {
    fn from(root: Root) -> Self {
        Self {
            owner: root.owner.into(),
            names: root.target.names.into_iter().map(Into::into).collect(),
            cuts: root.target.cuts.map(|cuts| (cuts.first(), cuts.last())),
            from: root.target.from,
            released: root.released.map(Into::into),
        }
    }
}

impl TryFrom<RootRecord> for Root {
    type Error = Anomaly;

    fn try_from(record: RootRecord) -> Result<Self> {
        let cuts = record
            .cuts
            .map(|(first, last)| match last {
                Some(last) => Cuts::range(first, last)
                    .ok_or_else(|| invalid("The ledger image contains an inverted cut range")),
                None => Ok(Cuts::suffix(first)),
            })
            .transpose()?;
        Ok(Self {
            owner: record.owner.into(),
            target: Target {
                names: unique_names(record.names)?,
                cuts,
                from: record.from,
            },
            released: record.released.map(Into::into),
        })
    }
}
