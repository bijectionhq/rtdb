use prost::{Message, Oneof};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use super::invalid;
use crate::log::proto;

mod shard;

#[derive(Message)]
pub(super) struct Record {
    // Exactly the tags of `Kind`'s variants: prost decodes only the tags listed here into the oneof, and panics on a
    // listed tag no variant has. The tags left out belonged to removed records and stay unused.
    // Tags 4, 5, 7, 8, 24, 26, 28, 29, 32, 33, 34, 36, 37, 39, 42, 53, 54, 55 retired into owner sections or removed.
    #[prost(oneof = "Kind", tags = "1, 21, 22, 23, 31, 38, 43, 44, 45, 46, 47, 48, 49, 50, 51")]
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
            FlushCut { through_tx, seal } => Kind::FlushCut(self::FlushCut { tx_lsn: through_tx.0, seal: seal.to_vec() }),
            Beacon => return Ok(None),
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
                Kind::FlushCut(cut) => Self::FlushCut {
                    through_tx: Version(cut.tx_lsn),
                    seal: cut.seal.try_into().map_err(|_| invalid("A flush cut's seal has a batch seal's bytes"))?,
                },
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
