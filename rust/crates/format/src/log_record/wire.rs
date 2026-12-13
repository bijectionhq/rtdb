use prost::{Message, Oneof};
use rtdb_value::error::{Anomaly, Result};

use super::invalid;

mod reservation;
mod shard;

#[derive(Message)]
pub(super) struct Record {
    // Exactly the tags of `Kind`'s variants: prost decodes only the tags listed here into the oneof, and panics on a
    // listed tag no variant has. The tags left out belonged to removed records and stay unused.
    // Tags 1, 4, 5, 7, 8, 21, 22, 23, 24, 26, 28, 29, 31, 32, 33, 34, 36, 37, 38, 39, 42, 53, 54, 55 retired into owner sections or removed; 43 to 46 (Slot, Settle, Apply, Void) retired by SHARD-v2 section 4; 51 (VersionLease) retired by SHARD-v2 section 3.
    #[prost(oneof = "Kind", tags = "47, 48, 49, 50, 52, 56, 57, 58, 59, 60, 62, 63, 64, 65, 66, 67, 68, 71, 72, 73")]
    kind: Option<Kind>,
}

#[derive(Oneof)]
enum Kind {
    // The record kinds SHARD-v1 and SHARD-v2 reserve for a database of more than one stream.
    #[prost(message, tag = "47")]
    Place(shard::Place),
    #[prost(message, tag = "48")]
    Adopted(shard::Adopted),
    #[prost(message, tag = "49")]
    Prepare(shard::Prepare),
    #[prost(message, tag = "50")]
    Stream(shard::ShardDatabase),
    #[prost(message, tag = "52")]
    Xact(shard::Xact),
    #[prost(message, tag = "56")]
    XactCopy(shard::XactCopy),
    #[prost(message, tag = "57")]
    Mark(shard::Mark),
    // SHARD-v2 R63: home's record of a receiver's durable `Adopted`. Additive: a reader that predates it refuses the frame.
    #[prost(message, tag = "58")]
    Adoption(shard::Adoption),
    // SHARD-v2 R40: one event of home's durable reservation book. Additive: a reader that predates it refuses the frame.
    #[prost(message, tag = "59")]
    Reservation(reservation::Reservation),
    // SHARD-v2 §5.1 K5, R56: home's write-ahead record of a scoped erase's grant. Additive: a reader that predates it refuses the frame.
    #[prost(message, tag = "60")]
    ScopedGrant(shard::ScopedGrant),
    // Tag 61 is reserved: it named `ScopeSwitch`, the switch-over stage SHARD-v2 §5.1 deleted when every placed database became
    // scoped from its first `Place` (R56). A frame that carries it is refused as an unknown record.
    // SHARD-v2 R60 L1, L2: home's records of a declared loss of an owner and its succession. Additive: a reader that predates
    // them refuses the frame, and only a database of shards that lost an owner writes one.
    #[prost(message, tag = "62")]
    ShardLossDeclared(shard::ShardLossDeclared),
    #[prost(message, tag = "63")]
    ShardSuccession(shard::ShardSuccession),
    // R79 §3.2: home's registration of an owner's segment. Only a placed database writes one; decoders and writers ship together.
    #[prost(message, tag = "64")]
    OwnerSegment(shard::OwnerSegment),
    #[prost(message, tag = "65")]
    Lease(shard::Lease),
    #[prost(message, tag = "66")]
    ScanCovered(shard::ScanCovered),
    #[prost(message, tag = "67")]
    Held(shard::Held),
    #[prost(message, tag = "68")]
    FenceIntent(shard::FenceIntent),
    // C9 permanently reserves FlushedPlace (69) and AdoptedRoots (70).
    #[prost(message, tag = "71")]
    CutoverChecked(shard::CutoverChecked),
    #[prost(message, tag = "72")]
    LossBatch(shard::LossBatch),
    #[prost(message, tag = "73")]
    LossOwnerDecided(shard::LossOwnerDecided),
}

impl Record {
    pub(super) fn decode_live(bytes: &[u8]) -> Result<Self> {
        use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

        let mut fields = bytes;
        while !fields.is_empty() {
            let (tag, wire) = decode_key(&mut fields).map_err(|error| invalid(error.to_string()))?;
            if matches!(tag, 69 | 70) {
                return Err(invalid("The log record carries a retired C9 field"));
            }
            if tag == 48 && wire == WireType::LengthDelimited {
                let length = usize::try_from(decode_varint(&mut fields).map_err(|error| invalid(error.to_string()))?)
                    .map_err(|_| invalid("The Adopted record is too large"))?;
                let (mut adopted, rest) = fields.split_at_checked(length).ok_or_else(|| invalid("The Adopted record is truncated"))?;
                while !adopted.is_empty() {
                    let (field, wire) = decode_key(&mut adopted).map_err(|error| invalid(error.to_string()))?;
                    if field == 7 {
                        return Err(invalid("The Adopted record carries the retired giver cover"));
                    }
                    skip_field(wire, field, &mut adopted, DecodeContext::default()).map_err(|error| invalid(error.to_string()))?;
                }
                fields = rest;
            } else {
                skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(|error| invalid(error.to_string()))?;
            }
        }
        Self::decode(bytes).map_err(|error| invalid(error.to_string()))
    }

    pub(super) fn from_log(record: &super::Record) -> Result<Option<Self>> {
        Ok(match record {
            super::Record::Beacon => None,
            super::Record::Reservation(record) => Some(Self { kind: Some(Kind::Reservation(reservation::encode(record))) }),
            super::Record::Shard(record) => Some(Self::from_shard(record)?),
        })
    }

    pub(super) fn from_shard(record: &super::ShardRecord) -> Result<Self> {
        Ok(Self { kind: Some(shard::encode(record)?) })
    }

    pub(super) fn scan_xact_cutover(self) -> Result<super::XactCutoverScan> {
        use super::{ShardRecord, XactCutoverScan, shard::AdoptedTail};

        if let Some(Kind::Xact(xact)) = self.kind {
            return shard::scan_xact(xact);
        }
        let record = match super::Record::try_from(self)? {
            super::Record::Shard(record) => record,
            super::Record::Reservation(_) => return Ok(XactCutoverScan::Ready),
            super::Record::Beacon => return Err(invalid("A shard operation section lacks its operation")),
        };
        Ok(match record {
            ShardRecord::Mark { w, last_grant, .. } => XactCutoverScan::Mark { through: w, last_grant },
            ShardRecord::ScopedGrant { v, coordinator, marked, .. } => XactCutoverScan::ScopedGrant { coordinator, v, marked },
            ShardRecord::Adopted { from, tail: AdoptedTail::Copied(copied), .. } => XactCutoverScan::Adopted { from, copied },
            placement @ (ShardRecord::Prepare { .. } | ShardRecord::Place { .. }
            | ShardRecord::Adoption { .. }
            | ShardRecord::Stream { .. } | ShardRecord::ShardSuccession { .. }
            | ShardRecord::CutoverChecked { .. }) => XactCutoverScan::Placement(Box::new(placement)),
            _ => XactCutoverScan::Ready,
        })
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
                Kind::Place(place) => Self::Shard(shard::placed(place)?),
                Kind::Adopted(adopted) => Self::Shard(shard::adopted(adopted)?),
                Kind::Prepare(prepare) => Self::Shard(shard::prepare(prepare)?),
                Kind::Stream(stream) => Self::Shard(shard::stream(stream)?),
                Kind::Mark(mark) => Self::Shard(shard::mark(mark)?),
                Kind::Lease(lease) => Self::Shard(shard::lease(lease)?),
                Kind::Adoption(adoption) => Self::Shard(shard::adoption(adoption)),
                Kind::Reservation(record) => Self::Reservation(reservation::decode(record)?),
                Kind::Xact(xact) => Self::Shard(shard::xact(xact)?),
                Kind::Held(held) => Self::Shard(shard::held(held)?),
                Kind::FenceIntent(intent) => Self::Shard(shard::fence_intent(intent)?),
                Kind::LossBatch(batch) => Self::Shard(shard::loss_batch(batch)?),
                Kind::LossOwnerDecided(decision) => Self::Shard(shard::loss_owner_decided(decision)?),
                Kind::CutoverChecked(checked) => Self::Shard(shard::cutover_checked(checked)?),
                Kind::XactCopy(copy) => Self::Shard(shard::copy(copy)?),
                Kind::ScopedGrant(grant) => Self::Shard(shard::scoped_grant(grant)?),
                Kind::ShardLossDeclared(declared) => Self::Shard(shard::loss_declared(declared)?),
                Kind::ShardSuccession(succession) => Self::Shard(shard::succession(succession)?),
                Kind::OwnerSegment(segment) => Self::Shard(shard::owner_segment(segment)?),
                Kind::ScanCovered(covered) => Self::Shard(shard::scan_covered(covered)?),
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
    fn retired_c9_fields_are_refused_alongside_live_record_kinds() {
        for tag in [69, 70] {
            let mut payload = field(tag);
            assert_eq!(Record::decode_live(&payload).err().unwrap().code, crate::errors::INVALID_LOG_ENVELOPE);
            payload.extend(field(49));
            assert_eq!(Record::decode_live(&payload).err().unwrap().code, crate::errors::INVALID_LOG_ENVELOPE);
        }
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
        assert!(variants.contains(&52), "{variants:?}");
        for tag in 1..=128 {
            let decoded = std::panic::catch_unwind(|| Record::decode(&field(tag)[..]))
                .unwrap_or_else(|_| panic!("the envelope lists tag {tag}, which no variant has"))
                .unwrap();
            assert_eq!(decoded.kind.is_some(), variants.contains(&tag), "tag {tag}");
        }
    }
}
