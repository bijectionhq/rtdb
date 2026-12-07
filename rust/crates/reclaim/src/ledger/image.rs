use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use {
    crate::{AllocationRecord, AllocationStatus, Cuts, EdgeSet, Epoch, Owner, Position, Reason, Root, RootId, Scope, SourcePosition, State, StateImage, Target},
    rtdb_budget::kernel::{Digest, DatabaseId, Name, Src},
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::{Coord, Cut, Edge, Intake, KeyName, ObjectName}};
use serde::{Deserialize, Serialize};

pub(super) type KeySettlements = BTreeMap<KeyName, u64>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    database: Digest,
    epoch: Option<Epoch>,
    head: Position,
    trim_floor: Position,
    source_floors: Vec<(Source, (i64, u64))>,
    allocations: Vec<(WireName, Allocation)>,
    roots: Vec<(u128, RootRecord)>,
    ended: Vec<(RootOwner, EndReason)>,
    clips: Vec<(Position, EndReason)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    key_settlements: Vec<KeySettlement>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeySettlement {
    domain: Digest,
    generation: u64,
    first_revision: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Source {
    Source,
    External(String),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum WireName {
    Object(Digest, u64),
    Position(Position),
    Source(Source, i64, u64),
    Cut(Digest, Position),
    Key(Digest, u64),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RootOwner {
    Session(Digest),
    Hold(u128),
    Fork(Digest),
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
    producer: Digest,
    digest: Option<Digest>,
    edges: RecordedEdges,
    status: Status,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RecordedEdges {
    Known(Vec<(WireName, Digest)>),
    Names(Vec<WireName>),
    Producer(Digest),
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
    names: Vec<WireName>,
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

fn unique_names(names: Vec<WireName>) -> Result<BTreeSet<Name>> {
    let count = names.len();
    let names = names.into_iter().map(Name::from).collect::<BTreeSet<_>>();
    if names.len() != count {
        return Err(invalid("The ledger image contains a repeated name"));
    }
    Ok(names)
}

pub(super) fn encode(state: &State, key_settlements: &KeySettlements) -> Result<Bytes> {
    Ok(
        serde_json::to_vec(&image_with_settlements(state.to_image(), key_settlements))
            .map_err(invalid)?
            .into(),
    )
}

fn image_with_settlements(state: StateImage, key_settlements: &KeySettlements) -> Image {
    let mut image = Image::from(state);
    image.key_settlements = key_settlements
        .iter()
        .map(|(key, revision)| KeySettlement {
            domain: key.domain.0,
            generation: key.generation,
            first_revision: *revision,
        })
        .collect();
    image
}

pub(super) fn decode(
    database: DatabaseId,
    revision: u64,
    bytes: &[u8],
) -> Result<(State, KeySettlements)> {
    let mut image: Image = serde_json::from_slice(bytes).map_err(invalid)?;
    let records = std::mem::take(&mut image.key_settlements);
    let state = State::restore(database, image.try_into()?)
        .map_err(|error| invalid(format!("Invalid durable ledger state: {error:?}")))?;
    let settlements = decode_key_settlements(records, revision, |name| state.is_settled(name))?;
    Ok((state, settlements))
}

fn decode_key_settlements(
    records: Vec<KeySettlement>,
    revision: u64,
    is_settled: impl Fn(&Name) -> bool,
) -> Result<KeySettlements> {
    unique_map(records.into_iter().map(|record| {
        let key = KeyName {
            domain: DatabaseId(record.domain),
            generation: record.generation,
        };
        if record.first_revision == 0
            || record.first_revision > revision
            || !is_settled(&Name::Key(key))
        {
            return Err(invalid(
                "The ledger image contains an invalid key settlement revision",
            ));
        }
        Ok((key, record.first_revision))
    }))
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
            key_settlements: Vec::new(),
        }
    }
}

impl TryFrom<Image> for StateImage {
    type Error = Anomaly;

    fn try_from(image: Image) -> Result<Self> {
        Ok(Self {
            database: DatabaseId(image.database),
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

impl From<Name> for WireName {
    fn from(name: Name) -> Self {
        match name {
            Name::Obj(ObjectName { database_id, seq }) => Self::Object(database_id.0, seq),
            Name::Version(Version(position)) => Self::Position(position),
            Name::Src(Intake { src, coord }) => Self::Source(src.into(), coord.t.0, coord.ord),
            Name::Cut(Cut {
                database_id,
                through,
            }) => Self::Cut(database_id.0, through.0),
            Name::Key(KeyName { domain, generation }) => Self::Key(domain.0, generation),
        }
    }
}

impl From<WireName> for Name {
    fn from(name: WireName) -> Self {
        match name {
            WireName::Object(producer, sequence) => Self::Obj(ObjectName {
                database_id: DatabaseId(producer),
                seq: sequence,
            }),
            WireName::Position(position) => Self::Version(Version(position)),
            WireName::Source(source, time, ordinal) => Self::Src(Intake {
                src: source.into(),
                coord: Coord {
                    t: Timestamp(time),
                    ord: ordinal,
                },
            }),
            WireName::Cut(database_id, position) => Self::Cut(Cut {
                database_id: DatabaseId(database_id),
                through: Version(position),
            }),
            WireName::Key(domain, generation) => Self::Key(KeyName {
                domain: DatabaseId(domain),
                generation,
            }),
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
            RootOwner::Session(id) => Self::Session(DatabaseId(id)),
            RootOwner::Hold(id) => Self::Hold(id),
            RootOwner::Fork(id) => Self::Fork(DatabaseId(id)),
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
                EdgeSet::Unknown(Scope::Producer(DatabaseId(producer)))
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
            producer: DatabaseId(record.producer),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DisposalImage, TerminalState, TerminalStateImage, erase::disposal::TerminalReadback};

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TerminalImage {
        ledger: Image,
        disposal: TerminalMarker,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TerminalMarker {
        database_id: Digest,
        final_position: Position,
        last_record_digest: Digest,
        terminal_digest: Digest,
        deadline: i64,
    }

    impl From<DisposalImage> for TerminalMarker {
        fn from(image: DisposalImage) -> Self {
            Self {
                database_id: image.terminal.database_id.0,
                final_position: image.terminal.final_database_position,
                last_record_digest: image.terminal.last_record_digest,
                terminal_digest: image.terminal.terminal_digest,
                deadline: image.deadline,
            }
        }
    }

    impl From<TerminalMarker> for DisposalImage {
        fn from(marker: TerminalMarker) -> Self {
            Self {
                terminal: TerminalReadback {
                    database_id: DatabaseId(marker.database_id),
                    final_database_position: marker.final_position,
                    last_record_digest: marker.last_record_digest,
                    terminal_digest: marker.terminal_digest,
                },
                deadline: marker.deadline,
            }
        }
    }

    fn encode_terminal(
        state: &TerminalState,
        key_settlements: &KeySettlements,
    ) -> Result<Bytes> {
        let image = state
            .to_image()
            .encode_with(|ledger, disposal| TerminalImage {
                ledger: image_with_settlements(ledger, key_settlements),
                disposal: disposal.into(),
            });
        Ok(serde_json::to_vec(&image).map_err(invalid)?.into())
    }

    fn decode_terminal(
        database: DatabaseId,
        revision: u64,
        bytes: &[u8],
    ) -> Result<(TerminalState, KeySettlements)> {
        let mut image: TerminalImage = serde_json::from_slice(bytes).map_err(invalid)?;
        let records = std::mem::take(&mut image.ledger.key_settlements);
        let state = TerminalState::restore(
            database,
            TerminalStateImage::from_authenticated_parts(
                image.ledger.try_into()?,
                image.disposal.into(),
            ),
        )
        .map_err(|error| invalid(format!("Invalid durable terminal ledger state: {error:?}")))?;
        let settlements = decode_key_settlements(records, revision, |name| state.is_settled(name))?;
        Ok((state, settlements))
    }

    #[test]
    fn ledger_terminal_codec_preserves_the_exact_authenticated_pair() {
        let database = DatabaseId([9; 32]);
        let active = State::new(database);
        let mut ledger = active.to_image();
        ledger.epoch = Some(2);
        ledger.head = 3;
        let disposal = DisposalImage {
            terminal: TerminalReadback {
                database_id: database,
                final_database_position: ledger.head,
                last_record_digest: [4; 32],
                terminal_digest: [5; 32],
            },
            deadline: 120,
        };
        let state = TerminalState::restore(
            database,
            TerminalStateImage::from_authenticated_parts(ledger, disposal),
        )
        .unwrap();
        let bytes = encode_terminal(&state, &KeySettlements::new()).unwrap();
        assert_eq!(
            decode_terminal(database, 1, &bytes).unwrap(),
            (state, KeySettlements::new()),
        );
        assert!(decode(database, 1, &bytes).is_err());
        assert!(
            decode_terminal(
                database,
                1,
                &encode(&active, &KeySettlements::new()).unwrap()
            )
            .is_err()
        );

        let mut mismatched: TerminalImage = serde_json::from_slice(&bytes).unwrap();
        mismatched.disposal.final_position += 1;
        let bytes = serde_json::to_vec(&mismatched).unwrap();
        assert!(decode_terminal(database, 1, &bytes).is_err());
    }

    #[test]
    fn ledger_image_preserves_shared_name_width_and_source_identity() {
        let identity = DatabaseId([0xd1; 32]);
        let names = [
            Name::Obj(ObjectName {
                database_id: identity,
                seq: u64::MAX,
            }),
            Name::Cut(Cut {
                database_id: identity,
                through: Version(u64::MAX - 1),
            }),
            Name::Key(KeyName {
                domain: identity,
                generation: u64::MAX,
            }),
            Name::Src(Intake {
                src: Src::External("tenant/δ/source".into()),
                coord: Coord {
                    t: Timestamp(i64::MIN),
                    ord: u64::MAX,
                },
            }),
        ];
        for name in names {
            let bytes = serde_json::to_vec(&WireName::from(name.clone())).unwrap();
            let restored = serde_json::from_slice::<WireName>(&bytes).unwrap();
            assert_eq!(Name::from(restored), name);
        }
    }
}
