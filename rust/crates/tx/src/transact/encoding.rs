//! The binary encoding of the branch transaction log records: the source
//! admission and the replica transaction decision (`dev/doc/db.allium`).
//!
//! The encoding is positional: a value's bytes carry no field names, so every
//! field is always written, and a type it reaches cannot need a self-describing
//! format to decode (no `untagged`, internally tagged or `flatten` shapes, no
//! `skip_serializing_if`). Integers are varints, sequences carry their length,
//! and trailing bytes are refused.

use bincode::Options;
use serde::{Deserialize, Serialize};

fn options() -> impl Options {
    bincode::DefaultOptions::new()
}

pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, bincode::Error> {
    options().serialize(value)
}

pub(crate) fn encode_into<T: Serialize + ?Sized>(
    writer: impl std::io::Write,
    value: &T,
) -> Result<(), bincode::Error> {
    options().serialize_into(writer, value)
}

/// Encodes `value` after one leading `version` byte, in a single allocation.
pub fn encode_versioned<T: Serialize + ?Sized>(version: u8, value: &T) -> Result<Vec<u8>, bincode::Error> {
    let size = usize::try_from(options().serialized_size(value)?).map_err(|_| bincode::ErrorKind::SizeLimit)?;
    let mut bytes = Vec::with_capacity(size + 1);
    bytes.push(version);
    encode_into(&mut bytes, value)?;
    Ok(bytes)
}

pub fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, bincode::Error> {
    options().deserialize(bytes)
}

/// Decodes the leading fields of a value's encoding, ignoring the bytes after them.
pub(super) fn decode_prefix<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, bincode::Error> {
    options().allow_trailing_bytes().deserialize(bytes)
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::meta::{BranchTable, FoldMetaEffect};
    use rtdb_value::id::TableRef;

    use super::super::Effect;
    use super::*;

    #[test]
    fn a_declared_definition_and_the_effect_after_it_round_trip_whether_or_not_the_table_is_erasable() {
        for erasable in [false, true] {
            let definition = BranchTable { erasable, ..BranchTable::default() };
            let effects = vec![
                Effect::Meta(FoldMetaEffect::Define { table: TableRef::new("public", "docs"), definition }),
                Effect::EraseVersions { table: TableRef::new("public", "docs"), id: rtdb_value::id::EntityId::Integer(1),
                    iid: rtdb_value::id::Iid([1; 16]), versions: Vec::new() },
            ];
            let decoded: Vec<Effect> = decode(&encode(&effects).unwrap()).unwrap();
            assert_eq!(format!("{decoded:?}"), format!("{effects:?}"), "erasable: {erasable}");
        }
    }

    /// A placed delete's staged effect takes a new tag after every earlier effect's, so a record written before it
    /// decodes as it did, and its row effect round-trips beside the delete by `_id` (SHARD-v1 §7, N = 1).
    #[test]
    fn a_placed_delete_takes_the_next_tags_and_round_trips() {
        use rtdb_value::{id::{EntityId, Iid}, time::Interval};
        use super::super::{PlacedEntity, RowEffect};

        let table = TableRef::new("public", "orders");
        let effect = Effect::DeletePlaced { table: table.clone(), id: EntityId::Integer(1), iid: Iid([7; 16]), valid: Interval::ALL };
        let encoded = encode(&effect).unwrap();
        let place = Effect::Place { table: table.clone(), placement: rtdb_value::id::PlacementClass::default() };
        assert_eq!(encoded[0], encode(&place).unwrap()[0] + 1, "the effect's tag follows Place's");
        assert_eq!(decode::<Effect>(&encoded).unwrap(), effect);
        assert_eq!(encode(&Effect::Delete { table: table.clone(), id: EntityId::Integer(1), valid: Interval::ALL }).unwrap()[0], 1,
            "a delete keeps its tag");

        let op = RowEffect::DeletePlaced { table: table.clone(), rows: vec![PlacedEntity { id: EntityId::Integer(1), locality: EntityId::Integer(9) }], valid: None };
        let encoded = encode(&op).unwrap();
        let delete = RowEffect::Delete { table: table.clone(), ids: Vec::new(), valid: None };
        assert_eq!(encoded[0], encode(&delete).unwrap()[0] + 1, "the placed delete's row effect tag follows Delete's");
        assert_eq!(format!("{:?}", decode::<RowEffect>(&encoded).unwrap()), format!("{op:?}"));

        let reindex = Effect::CensusIndex { table, rows: vec![(Iid([9; 16]), vec![(Interval::ALL, 24)])] };
        let encoded = encode(&reindex).unwrap();
        assert_eq!(encoded[0], encode(&effect).unwrap()[0] + 1, "the census index effect's tag follows DeletePlaced's");
        assert_eq!(decode::<Effect>(&encoded).unwrap(), reindex);
    }
}
