//! SQL row images for the shared retained-event fold.

use std::collections::{BTreeMap, BTreeSet};

use crate::{history::DbHead, snapshot::Snapshot};
use rtdb_format::{
    derived::IndexDeclaration,
    event::{StoredEvent, StoredOperation, written_basis},
    ordered_index_key::{AtomRef, KeyCodec, float_order},
};
use rtdb_typed::{
    derive::{IndexTarget, ProjectableImage},
    index::{projection::{RowImage, VersionId}, section::{IndexDelta, Section, SectionKey}},
    model::ColumnDef,
};
use rtdb_value::{
    error::Result,
    id::Iid,
    index_key::FieldValue,
    timestamp::Timestamp,
    value::Value,
};

use super::{SectionDerivation, derive::{derive_events, derive_file, version_of}, section_missing, sql_ordered_target};

struct SqlImage<'a> {
    event: &'a StoredEvent,
    cells: &'a rtdb_value::ordered::StructFields<Value>,
}

impl<'a> SqlImage<'a> {
    fn retained(event: &'a StoredEvent, generation: u64) -> Result<Option<Self>> {
        let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
        if generation > 0 && written_basis(event).is_none_or(|basis| basis.position() < generation) {
            return Ok(None);
        }
        Ok(Some(Self { event, cells }))
    }
}

impl RowImage for &SqlImage<'_> {
    fn place(&self) -> &[u8] { &[] }

    fn id(&self) -> &[u8] { &self.event.iid.0 }

    fn version(&self) -> VersionId { version_of(self.event) }

    fn field(&self, column: &str) -> FieldValue<'_> {
        match self.cells.get(column) {
            Some(Value::Utf8(value)) => FieldValue::Utf8(value),
            Some(Value::Binary(value)) => FieldValue::Binary(value),
            Some(Value::Null | Value::Undefined) | None => FieldValue::Null,
            Some(_) => FieldValue::Composite,
        }
    }

    fn append_ordered_field(&self, column: &str, key: &mut Vec<u8>) -> bool {
        let atom = match self.cells.get(column) {
            None => AtomRef::Null,
            Some(Value::F32(value)) => AtomRef::FloatOrder(float_order(f64::from(*value))),
            Some(Value::F64(value)) => AtomRef::FloatOrder(float_order(*value)),
            Some(value) => AtomRef::of(value).unwrap_or(AtomRef::Unordered),
        };
        KeyCodec::encode_atom(atom, key);
        true
    }
}

impl ProjectableImage for SqlImage<'_> {
    fn project<'a>(&'a self, _: &'a [ColumnDef]) -> impl RowImage + 'a { self }

    fn expires(&self) -> Option<i64> { None }
}

/// The SQL sections maintained by the declarations in force at a pinned cut.
pub struct SqlDerivation {
    targets: BTreeMap<SectionKey, IndexTarget<'static>>,
}

impl SqlDerivation {
    pub fn at(meta: &DbHead, snapshot: &Snapshot, time: Timestamp, declarations: &[IndexDeclaration]) -> Result<Self> {
        let mut targets = BTreeMap::new();
        for declaration in declarations {
            if !snapshot.placement(&declaration.table).is_home() { continue; }
            let Some(definition) = meta.definition_at(&declaration.table, time) else { continue; };
            if let Some(target) = sql_ordered_target(declaration, definition.generation)? {
                targets.insert(target.key.clone(), target);
            }
        }
        Ok(Self { targets })
    }

    pub fn keys(&self) -> impl Iterator<Item = &SectionKey> { self.targets.keys() }

    pub fn maintains(&self, key: &SectionKey) -> bool { self.targets.contains_key(key) }
}

impl SectionDerivation for SqlDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let target = self.targets.get(key).ok_or_else(|| section_missing(&key.table))?;
        derive_file(target, file, histories, |event| SqlImage::retained(event, key.generation))
    }
}

/// Derive only the current write's events, using retained versions to establish their before-images.
pub fn write_entries(
    targets: &[IndexTarget<'_>], events: &[StoredEvent], histories: &[Vec<StoredEvent>], generation: u64,
) -> Result<IndexDelta> {
    let written = events.iter().map(version_of).collect::<BTreeSet<_>>();
    derive_events(
        targets,
        histories.iter().flatten().chain(events),
        |event| written.contains(&version_of(event)),
        |event| SqlImage::retained(event, generation),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::ordered_index_key::{Atom, ORDERED_KIND};
    use rtdb_typed::index::section::{EraseMask, IndexRead, ScanDirection};
    use rtdb_value::{
        id::TableRef,
        index_key::{ordered_place, prefix_range, split_ordered_place},
        ordered::StructFields,
        position::TxId,
        time::{EventPosition, Interval, TemporalBounds},
    };

    #[test]
    fn sql_ordered_file_repair_nets_wide_scalar_keys_at_both_temporal_windows() {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "scores"),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let target = sql_ordered_target(&declaration, 0).unwrap().unwrap();
        let key = target.key.clone();
        let put = |at, score, start, end| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time: Interval::from_micros(start, end).unwrap(),
            operation: StoredOperation::Put(StructFields::from([("score".into(), score)])),
            recency: None,
        };
        let first = put(1, Value::U64(u64::MAX), 0, 30);
        let replacement = put(2, Value::I64(-8), 10, 20);
        let histories = BTreeMap::from([(first.iid, vec![replacement.clone(), first.clone()])]);
        let fresh = write_entries(
            std::slice::from_ref(&target), std::slice::from_ref(&replacement), &[vec![first.clone()]], 0,
        ).unwrap().remove(&key).unwrap();
        let derivation = SqlDerivation { targets: BTreeMap::from([(key.clone(), target)]) };
        let sections = [
            derivation.derive(&key, std::slice::from_ref(&first), &histories).unwrap(),
            derivation.derive(&key, std::slice::from_ref(&replacement), &histories).unwrap(),
        ];
        assert_eq!(sections[1], Section::new(fresh));

        let atoms = |cut, system, valid, mask| {
            let read = IndexRead::new(&sections, cut, mask);
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system, system + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            read.entries_bitemporal(&prefix_range(ordered_place(b"")), ScanDirection::Forward, bounds, 20)
                .map(|entry| {
                    let (_, mut rest) = split_ordered_place(&entry.key).unwrap();
                    (KeyCodec::decode_atom(&mut rest).unwrap(), entry.version)
                }).collect::<Vec<_>>()
        };
        let mask = EraseMask::default();
        let wide = Atom::Integer(i128::from(u64::MAX));
        assert_eq!(atoms(1, 10, 15, &mask), [(wide.clone(), version_of(&first))]);
        assert_eq!(atoms(2, 20, 15, &mask), [(Atom::Integer(-8), version_of(&replacement))]);
        assert_eq!(atoms(2, 20, 25, &mask), [(wide, version_of(&first))]);
        let mask = EraseMask::new([version_of(&first)]);
        assert!(atoms(2, 20, 25, &mask).is_empty());
    }
}
