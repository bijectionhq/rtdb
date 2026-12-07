use prost::{Message, Oneof};
use crate::log_record::restore::{RestoreCutProof, RestoreScopeChange, RestoredCutSeal};
use rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}, coord::Cut as Basis};
use uuid::Uuid;

use super::invalid;
use crate::log::proto;

mod shard;

#[derive(Message)]
pub(super) struct Record {
    // Exactly the tags of `Kind`'s variants: prost decodes only the tags listed here into the oneof, and panics on a
    // listed tag no variant has. The tags left out belonged to removed records and stay unused.
    // Tags 4, 5, 7, 8, 24, 26, 28, 29, 32, 33, 34, 36, 37, 39, 42 retired into owner sections or removed.
    #[prost(oneof = "Kind", tags = "1, 21, 22, 23, 31, 38, 43, 44, 45, 46, 47, 48, 49, 50, 51, 53, 54, 55")]
    kind: Option<Kind>,
}

#[derive(Oneof)]
enum Kind {
    #[prost(message, tag = "1")]
    Tx(Tx),
    #[prost(message, tag = "21")]
    Publish(proto::Publication),
    #[prost(message, tag = "22")]
    RootPublish(proto::CheckpointPublish),
    #[prost(message, tag = "23")]
    Removed(proto::Removed),
    #[prost(message, tag = "31")]
    FlushCut(FlushCut),
    #[prost(message, tag = "55")]
    Restored(Restored),
    #[prost(message, tag = "38")]
    SketchesDropped(SketchesDropped),
    // The record kinds SHARD-v1 reserves for a database of more than one stream.
    #[prost(message, tag = "43")]
    Slot(shard::Slot),
    #[prost(message, tag = "44")]
    ShardSettle(shard::ShardSettle),
    #[prost(message, tag = "45")]
    Apply(shard::Apply),
    #[prost(message, tag = "46")]
    Void(shard::Void),
    #[prost(message, tag = "47")]
    Place(shard::Place),
    #[prost(message, tag = "48")]
    Adopted(shard::Adopted),
    #[prost(message, tag = "49")]
    Prepare(shard::ShardDatabase),
    #[prost(message, tag = "50")]
    Stream(shard::ShardDatabase),
    #[prost(message, tag = "51")]
    VersionLease(shard::VersionLease),
    #[prost(message, tag = "53")]
    CensusRegister(CensusRegister),
    #[prost(message, tag = "54")]
    LineageMask(LineageMask),
}

#[derive(Message)]
struct LineageMask {
    #[prost(message, repeated, tag = "1")]
    erases: Vec<LineageMaskEntry>,
    #[prost(message, repeated, tag = "2")]
    revocations: Vec<LineageMaskEntry>,
    #[prost(message, repeated, tag = "3")]
    census: Vec<PersistedCensus>,
}

#[derive(Message)]
struct LineageMaskEntry {
    #[prost(bytes = "vec", tag = "1")]
    database_id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    position: u64,
}

#[derive(Message)]
struct CensusRegister {
    #[prost(uint32, tag = "1")]
    previous: u32,
    #[prost(uint32, tag = "2")]
    version: u32,
    #[prost(message, repeated, tag = "3")]
    groups: Vec<CensusGroup>,
    #[prost(message, repeated, tag = "4")]
    census: Vec<PersistedCensus>,
    #[prost(message, repeated, tag = "5")]
    counters: Vec<CensusCounter>,
}

#[derive(Message)]
struct PersistedCensus {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    digest: Vec<u8>,
}

#[derive(Message)]
struct CensusGroup {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bytes = "vec", tag = "2")]
    prefix: Vec<u8>,
}

#[derive(Message)]
struct CensusCounter {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    schema: String,
    #[prost(string, tag = "3")]
    table: String,
    #[prost(bytes = "vec", tag = "4")]
    key: Vec<u8>,
    #[prost(string, tag = "5")]
    field: String,
}

#[derive(Message)]
struct SketchesDropped {
    #[prost(message, repeated, tag = "1")]
    tables: Vec<DroppedSketches>,
}

#[derive(Message)]
struct DroppedSketches {
    #[prost(uint32, tag = "1")]
    oid: u32,
    #[prost(int64, tag = "2")]
    through: i64,
}

#[derive(Message)]
struct Restored {
    #[prost(int64, tag = "1")]
    cap: i64,
    #[prost(uint64, tag = "2")]
    position: u64,
    #[prost(uint64, tag = "3")]
    at: u64,
    #[prost(bytes, tag = "4")]
    root: Vec<u8>,
    #[prost(bytes, tag = "5")]
    kept: Vec<u8>,
    #[prost(string, tag = "6")]
    kept_name: String,
    #[prost(message, optional, tag = "7")]
    scope_change: Option<RestoreScope>,
    #[prost(message, repeated, tag = "8")]
    census: Vec<PersistedCensus>,
    #[prost(uint64, optional, tag = "9")]
    previous_marker: Option<u64>,
}

#[derive(Message)]
struct RestoreScope {
    #[prost(bytes, tag = "1")]
    database: Vec<u8>,
    #[prost(bytes, tag = "2")]
    retry_digest: Vec<u8>,
    #[prost(uint64, tag = "3")]
    predecessor_epoch: u64,
    #[prost(uint64, tag = "4")]
    successor_epoch: u64,
    #[prost(string, tag = "5")]
    pool: String,
    #[prost(string, tag = "6")]
    cell: String,
    #[prost(int64, optional, tag = "7")]
    cut_time_micros: Option<i64>,
    #[prost(bytes, optional, tag = "9")]
    kept_database: Option<Vec<u8>>,
    #[prost(oneof = "RestoreProof", tags = "8, 10, 11, 12")]
    proof: Option<RestoreProof>,
}

#[derive(Oneof)]
enum RestoreProof {
    #[prost(message, tag = "8")]
    Exact(RestoreSeal),
    #[prost(bytes, tag = "10")]
    ForkBirth(Vec<u8>),
    #[prost(message, tag = "11")]
    DeclaredLoss(RestoreLoss),
    #[prost(message, tag = "12")]
    Genesis(RestoreGenesis),
}

#[derive(Message)]
struct RestoreGenesis {}

#[derive(Message)]
struct RestoreLoss {}

#[derive(Message)]
struct RestoreSeal {
    #[prost(bytes, tag = "1")]
    frame_digest: Vec<u8>,
    #[prost(bytes, tag = "2")]
    sealed: Vec<u8>,
}

impl From<&RestoreScopeChange> for RestoreScope {
    fn from(scope: &RestoreScopeChange) -> Self {
        Self {
            database: scope.database.to_vec(),
            retry_digest: scope.retry_digest.to_vec(),
            predecessor_epoch: scope.predecessor_epoch,
            successor_epoch: scope.successor_epoch,
            pool: scope.pool.clone(),
            cell: scope.cell.clone(),
            cut_time_micros: scope.cut_time_micros,
            proof: scope.proof.as_ref().map(|proof| match proof {
                RestoreCutProof::Genesis => RestoreProof::Genesis(RestoreGenesis {}),
                RestoreCutProof::Exact(seal) => RestoreProof::Exact(RestoreSeal {
                    frame_digest: seal.frame_digest.to_vec(), sealed: seal.sealed.clone(),
                }),
                RestoreCutProof::ForkBirth(birth) => RestoreProof::ForkBirth(birth.clone()),
                RestoreCutProof::DeclaredLoss => RestoreProof::DeclaredLoss(RestoreLoss {}),
            }),
            kept_database: scope.kept_database.map(|database| database.to_vec()),
        }
    }
}

impl TryFrom<RestoreScope> for RestoreScopeChange {
    type Error = Anomaly;

    fn try_from(scope: RestoreScope) -> Result<Self> {
        let malformed = || invalid("A restore has an invalid scope or receipt");
        if scope.predecessor_epoch == 0 || scope.successor_epoch <= scope.predecessor_epoch
            || scope.pool.is_empty() || scope.cell.is_empty()
        {
            return Err(malformed());
        }
        let proof = match scope.proof.ok_or_else(malformed)? {
            RestoreProof::Genesis(_) => RestoreCutProof::Genesis,
            RestoreProof::Exact(seal) => RestoreCutProof::Exact(RestoredCutSeal {
                frame_digest: seal.frame_digest.try_into().map_err(|_| malformed())?, sealed: seal.sealed,
            }),
            RestoreProof::ForkBirth(birth) => RestoreCutProof::ForkBirth(birth),
            RestoreProof::DeclaredLoss(_) => RestoreCutProof::DeclaredLoss,
        };
        Ok(Self {
            database: scope.database.try_into().map_err(|_| malformed())?,
            retry_digest: scope.retry_digest.try_into().map_err(|_| malformed())?,
            predecessor_epoch: scope.predecessor_epoch,
            successor_epoch: scope.successor_epoch,
            pool: scope.pool,
            cell: scope.cell,
            cut_time_micros: scope.cut_time_micros,
            proof: Some(proof),
            kept_database: scope.kept_database.map(|database| database.try_into().map_err(|_| malformed())).transpose()?,
        })
    }
}

#[derive(Message)]
struct FlushCut {
    #[prost(uint64, tag = "1")]
    tx_lsn: u64,
    #[prost(bytes = "vec", tag = "2")]
    seal: Vec<u8>,
}

#[derive(Message)]
struct Tx {
    #[prost(bytes, tag = "1")]
    payload: Vec<u8>,
    #[prost(string, repeated, tag = "2")]
    objects: Vec<String>,
}

impl Record {
    pub(super) fn from_log(record: &super::Record) -> Result<Option<Self>> {
        use super::Record::*;
        let kind = match record {
            Tx { payload, objects } => Kind::Tx(self::Tx {
                payload: payload.clone(),
                objects: objects.iter().map(ToString::to_string).collect(),
            }),
            Publish(record) => {
                record.check_planned()?;
                Kind::Publish(record.into())
            }
            RootPublish(root_publish) => Kind::RootPublish(root_publish.clone().try_into()?),
            Removed { names } => Kind::Removed(proto::Removed {
                names: names.iter().copied().map(Into::into).collect(),
            }),
            Restored { cap, position, at, root, kept, scope_change, previous_marker, census } => {
                if previous_marker.is_some_and(|marker| marker.0 == 0) {
                    return Err(invalid("A restore predecessor marker must be nonzero"));
                }
                Kind::Restored(self::Restored {
                    cap: *cap, position: position.0, at: at.0, root: root.to_vec(),
                    kept: kept.as_ref().map_or_else(Vec::new, |kept| kept.child.as_bytes().to_vec()),
                    kept_name: kept.as_ref().map_or_else(String::new, |kept| kept.name.clone()),
                    scope_change: scope_change.as_ref().map(RestoreScope::from),
                    census: encode_census(census)?,
                    previous_marker: previous_marker.map(|marker| marker.0),
                })
            }
            CensusRegister { previous, declaration, census } => Kind::CensusRegister(self::CensusRegister {
                previous: *previous,
                version: declaration.version(),
                groups: declaration.groups().iter().map(|group| CensusGroup {
                    name: group.name.clone(), prefix: group.prefix.clone(),
                }).collect(),
                census: encode_census(census)?,
                counters: declaration.counters().iter().map(|counter| CensusCounter {
                    name: counter.name.clone(), schema: counter.table.schema.clone(), table: counter.table.table.clone(),
                    key: counter.key.clone(), field: counter.field.clone(),
                }).collect(),
            }),
            FlushCut { through_tx, seal } => Kind::FlushCut(self::FlushCut { tx_lsn: through_tx.0, seal: seal.to_vec() }),
            Beacon => return Ok(None),
            LineageMask { erases, census } => Kind::LineageMask(self::LineageMask {
                erases: erases.iter().map(|(database_id, position)| LineageMaskEntry {
                    database_id: database_id.to_vec(), position: *position,
                }).collect(),
                revocations: Vec::new(),
                census: encode_census(census)?,
            }),
            SketchesDropped { tables } => Kind::SketchesDropped(self::SketchesDropped {
                tables: tables.iter().map(|table| self::DroppedSketches { oid: table.oid, through: table.through }).collect(),
            }),
            Shard(record) => shard::encode(record),
        };
        Ok(Some(Self { kind: Some(kind) }))
    }
}

impl TryFrom<Record> for super::Record {
    type Error = Anomaly;

    fn try_from(record: Record) -> Result<Self> {
        Ok(
            match record
                .kind
                .ok_or_else(|| invalid("Log record has no recognised kind"))?
            {
                Kind::Tx(tx) => Self::Tx {
                    payload: tx.payload,
                    objects: tx
                        .objects
                        .iter()
                        .map(|key| key.parse())
                        .collect::<Result<_>>()?,
                },
                Kind::Publish(publication) => {
                    let record: crate::PublishRecord = publication.try_into()?;
                    record.check_planned()?;
                    Self::Publish(record)
                }
                Kind::RootPublish(root_publish) => Self::RootPublish(root_publish.try_into()?),
                Kind::Removed(removed) => Self::Removed {
                    names: rtdb_budget::kernel::Removed::try_from(removed)?.names,
                },
                Kind::Restored(restored) => {
                    if restored.previous_marker == Some(0) {
                        return Err(invalid("A restore predecessor marker must be nonzero"));
                    }
                    Self::Restored {
                        cap: restored.cap, position: Version(restored.position), at: Lsn(restored.at),
                        scope_change: restored.scope_change.map(RestoreScopeChange::try_from).transpose()?,
                        root: restored.root.try_into().map_err(|_| invalid("A restored root digest has 32 bytes"))?,
                        kept: match (restored.kept.is_empty(), restored.kept_name.is_empty()) {
                            (true, true) => None,
                            (false, false) => Some(super::KeptFork { child: uuid(&restored.kept)?, name: restored.kept_name }),
                            _ => return Err(invalid("A kept fork has both a child and a name")),
                        },
                        previous_marker: restored.previous_marker.map(Version),
                        census: decode_census(restored.census)?,
                    }
                }
                Kind::CensusRegister(register) => Self::CensusRegister {
                    previous: register.previous,
                    declaration: crate::census::CensusRegister::with_counters(
                        register.version,
                        register.groups.into_iter().map(|group| crate::census::CensusGroup {
                            name: group.name, prefix: group.prefix,
                        }).collect(),
                        register.counters.into_iter().map(|counter| crate::census::CensusCounter {
                            name: counter.name, table: rtdb_value::id::TableRef::new(counter.schema, counter.table),
                            key: counter.key, field: counter.field,
                        }).collect(),
                    )?,
                    census: decode_census(register.census)?,
                },
                Kind::FlushCut(cut) => Self::FlushCut {
                    through_tx: Version(cut.tx_lsn),
                    seal: cut.seal.try_into().map_err(|_| invalid("A flush cut's seal has a batch seal's bytes"))?,
                },
                Kind::LineageMask(mask) => {
                    if mask.erases.is_empty() {
                        return Err(invalid("A lineage mask names at least one ancestor erase"));
                    }
                    let decode_entry = |entry: LineageMaskEntry| -> Result<([u8; 16], u64)> {
                        let database_id: [u8; 16] = entry.database_id.try_into()
                            .map_err(|_| invalid("A lineage mask names its ancestor by 16 bytes"))?;
                        Ok((database_id, entry.position))
                    };
                    Self::LineageMask {
                        erases: mask.erases.into_iter().map(decode_entry).collect::<Result<_>>()?,
                        census: decode_census(mask.census)?,
                    }
                }
                Kind::SketchesDropped(dropped) => {
                    if dropped.tables.is_empty() {
                        return Err(invalid("A sketch drop names no table"));
                    }
                    Self::SketchesDropped {
                        tables: dropped.tables.into_iter().map(|table| crate::catalog::entry::DroppedSketches { oid: table.oid, through: table.through }).collect(),
                    }
                }
                Kind::Slot(slot) => Self::Shard(shard::slot(slot)?),
                Kind::ShardSettle(settle) => Self::Shard(shard::settle(settle)?),
                Kind::Apply(apply) => Self::Shard(shard::apply(apply)),
                Kind::Void(void) => Self::Shard(shard::void(void)),
                Kind::Place(place) => Self::Shard(shard::placed(place)?),
                Kind::Adopted(adopted) => Self::Shard(shard::adopted(adopted)?),
                Kind::Prepare(prepare) => Self::Shard(shard::prepare(prepare)?),
                Kind::Stream(stream) => Self::Shard(shard::stream(stream)?),
                Kind::VersionLease(lease) => Self::Shard(shard::lease(lease)),
            },
        )
    }
}

fn uuid(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).map_err(|err| invalid(err.to_string()))
}

fn encode_census(census: &[super::PersistedCensus]) -> Result<Vec<PersistedCensus>> {
    if census.is_empty() {
        return Err(invalid("A census-changing record carries its persisted census snapshots"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut encoded = Vec::with_capacity(census.len());
    for entry in census {
        if !seen.insert(entry.shard) {
            return Err(invalid("A record names a shard's persisted census more than once"));
        }
        encoded.push(PersistedCensus { shard: entry.shard.0, digest: entry.digest.to_vec() });
    }
    Ok(encoded)
}

fn decode_census(census: Vec<PersistedCensus>) -> Result<Vec<super::PersistedCensus>> {
    if census.is_empty() {
        return Err(invalid("A census-changing record carries its persisted census snapshots"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut decoded = Vec::with_capacity(census.len());
    for entry in census {
        let shard = crate::log_record::shard::ShardId(entry.shard);
        if !seen.insert(shard) {
            return Err(invalid("A record names a shard's persisted census more than once"));
        }
        let digest = entry.digest.try_into().map_err(|_| invalid("A persisted census digest has 32 bytes"))?;
        decoded.push(super::PersistedCensus { shard, digest });
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::encoding::{DecodeContext, WireType, encode_key, encode_varint};

    fn field(tag: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode_key(tag, WireType::LengthDelimited, &mut bytes);
        encode_varint(0, &mut bytes);
        bytes
    }

    #[test]
    fn the_envelope_decodes_into_its_oneof_exactly_the_tags_of_kinds_variants() {
        // prost's generated `Kind::merge` panics on a tag no variant has, so it names the variants' tags.
        let variants: Vec<u32> = (1..=128)
            .filter(|&tag| {
                std::panic::catch_unwind(|| {
                    let mut kind = None;
                    Kind::merge(&mut kind, tag, WireType::LengthDelimited, &mut &[0u8][..], DecodeContext::default())
                }).is_ok()
            })
            .collect();
        assert!(variants.contains(&1), "{variants:?}");
        for tag in 1..=128 {
            let decoded = std::panic::catch_unwind(|| Record::decode(&field(tag)[..]))
                .unwrap_or_else(|_| panic!("the envelope lists tag {tag}, which no variant has"))
                .unwrap();
            assert_eq!(decoded.kind.is_some(), variants.contains(&tag), "tag {tag}");
        }
    }
}
