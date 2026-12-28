#[path = "lineage_mask_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_mask_step;
#[path = "lineage_mask_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_mask_w50_step;

use prost::Message;
use rtdb_storage_encoding::{coord::{DatabaseId, Version}, record_reader::RecordReader, schema::{Schema, SchemaId}};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    proto,
    schemas::{LINEAGE_MASK_ID, LINEAGE_MASK_NAME},
    sections::invalid,
};

use super::{
    hold_and_mask_fields::{self as fields, Mark, MaskedFacts, MaskedFields, SubjectFields, SubjectRow, Told}, InheritedEraseMarks, MaskedGroup, MaskedRow,
    MaskedTextSubjects,
};

/// The list that the record counted, or a refusal: a row or a mark that got lost would stay readable after its erase.
fn listed<T>(count: Option<u64>, list: Vec<T>, name: &'static str) -> Result<Vec<T>> {
    rtdb_storage_encoding::needed::whole(name, count, list).map_err(|refused| invalid(format!("A lineage mask's {refused}")))
}

const MASK: RecordReader = RecordReader::new(crate::errors::FOLD_INVALID_SECTION, "A lineage mask");

/// Inherited ancestor erasures applied to this database's fold. Masking.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LineageMask {
    pub erases: Vec<(DatabaseId, Version)>,
    /// The rows the erases end whose counts a total keeps, captured payload-free before the mask applied (SHARD-v2 R44).
    /// A record can carry none although it ended such rows: it then settles nothing.
    pub rows: Vec<MaskedRow>,
    /// The erase marks of the rows the erases name, which every owner retires from the text sources it holds when the record
    /// folds (SHARD-v2 R57 §3.1, R51): no owner can read the ancestor's ledger at a replay. Additive: empty at one shard, where
    /// the record's `TextEraseCorrections` section carries the evidence, and in a record written before it.
    pub subjects: MaskedTextSubjects,
}

impl Schema for LineageMask {
    const NAME: &'static str = LINEAGE_MASK_NAME;
    const ID: SchemaId = LINEAGE_MASK_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if !lineage_mask_step::names_ancestor(self.erases.len()) {
            return Err(invalid("A lineage mask names at least one ancestor erase"));
        }
        for ((issuer_slot, _, _), marks) in &self.subjects {
            check_subject(&self.erases, *issuer_slot, marks)?;
        }
        let (rows_count, subjects_count) = lineage_mask_step::list_counts(self.rows.len(), self.subjects.len());
        Ok(proto::LineageMask {
            erases: self.erases.iter().map(|(database_id, version)| {
                let (position, reflected_at) = lineage_mask_step::entry_fields(version.0);
                proto::LineageMaskEntry { database_id: Some(database_id.0.to_vec()), position, reflected_at }
            }).collect(),
            rows: self.rows.iter().map(masked_row_to_proto).collect(),
            subjects: self.subjects.iter().map(masked_subject_to_proto).collect(),
            rows_count,
            subjects_count,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::LineageMask::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::LineageMask> for LineageMask {
    type Error = Anomaly;

    fn try_from(mask: proto::LineageMask) -> Result<Self> {
        if !lineage_mask_step::names_ancestor(mask.erases.len()) {
            return Err(invalid("A lineage mask names at least one ancestor erase"));
        }
        let erases = mask.erases.into_iter().map(erase_entry).collect::<Result<Vec<_>>>()?;
        let rows = listed(mask.rows_count, mask.rows, "rows")?.into_iter().map(masked_row_of_proto).collect::<Result<Vec<_>>>()?;
        let mut subjects = MaskedTextSubjects::new();
        for subject in listed(mask.subjects_count, mask.subjects, "subjects")? {
            let (address, marks) = masked_subject_of_proto(subject)?;
            check_subject(&erases, address.0, &marks)?;
            MASK.once(subjects.insert(address, marks).is_none(), "a row's erase marks for one issuer")?;
        }
        Ok(Self { erases, rows, subjects })
    }
}

fn check_subject(erases: &[(DatabaseId, Version)], slot: u32, marks: &InheritedEraseMarks) -> Result<()> {
    let (_, through) = lineage_mask_step::issuer_index(slot, erases.len()).and_then(|index| erases.get(index))
        .ok_or_else(|| invalid("A lineage mask subject names an unknown issuer slot"))?;
    if !marks.within_prefix(through.0) {
        return Err(invalid("A lineage mask subject lies beyond its issuer prefix"));
    }
    Ok(())
}

fn erase_entry(entry: proto::LineageMaskEntry) -> Result<(DatabaseId, Version)> {
    if !lineage_mask_step::uses_frame(entry.reflected_at) {
        return Err(invalid("A lineage mask record takes its version from its frame"));
    }
    let database_id = entry.database_id.as_deref().and_then(lineage_mask_step::identifier)
        .map(DatabaseId).ok_or_else(|| invalid("A lineage mask names its ancestor by 16 bytes"))?;
    let position = entry.position.ok_or_else(|| invalid("A lineage mask entry requires its position"))?;
    Ok((database_id, Version(position)))
}

fn masked_row_to_proto(row: &MaskedRow) -> proto::MaskedRowEntry {
    fields::masked_row_message(MaskedFacts {
        schema: row.table.schema.clone(), table: row.table.table.clone(), generation: row.generation,
        place: row.place.clone(),
        cell: match row.cell { rtdb_domain::cell::Cell::Home => None, rtdb_domain::cell::Cell::At(cell) => Some(cell) },
        row: row.row.to_vec(), version: stored_mark(&row.version), deadline: row.deadline,
        projections: row.projections.iter().map(|projection| projection.to_vec()).collect(),
        groups: row.groups.iter().map(|group| proto::MaskedGroupEntry {
            projection: Some(group.projection.to_vec()), expiry_folded: Some(group.expiry_folded),
            ordered_group: Some(group.group.key().to_vec()),
            sums_i128: group.group.sums().iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
        }).collect(),
    })
}

fn stored_mark(mark: &rtdb_fold_core::erasure::EraseMark) -> Mark {
    Mark { time: mark.time.0, version: mark.version, ordinal: mark.ordinal }
}

fn erase_mark(mark: Mark) -> rtdb_fold_core::erasure::EraseMark {
    rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(mark.time), version: mark.version, ordinal: mark.ordinal }
}

fn masked_subject_to_proto(
    ((issuer_slot, table, iid), marks): (&(u32, rtdb_storage_encoding::id::TableRef, rtdb_storage_encoding::id::Iid), &InheritedEraseMarks),
) -> proto::MaskedSubjectEntry {
    fields::masked_subject_message(SubjectRow {
        issuer_slot: *issuer_slot,
        schema: table.schema.clone(), table: table.table.clone(), row: iid.0.to_vec(),
        through: marks.through.as_ref().map(stored_mark),
        exact: marks.exact.iter().map(|mark| fields::exact_mark_message(stored_mark(mark))).collect(),
    })
}

fn masked_subject_of_proto(
    subject: proto::MaskedSubjectEntry,
) -> Result<((u32, rtdb_storage_encoding::id::TableRef, rtdb_storage_encoding::id::Iid), InheritedEraseMarks)> {
    let missing = || invalid("A lineage mask subject requires its issuer slot, table, row and marks");
    let SubjectFields { issuer_slot, schema, table, row, through, exact, exact_count } = fields::masked_subject(subject);
    let exact = listed(exact_count, exact, "exact")?;
    let through = match through {
        Told::Whole(mark) => Some(erase_mark(mark)),
        Told::Nothing => None,
        Told::Torn => return Err(missing()),
    };
    let exact = MASK.set(exact.into_iter().map(|mark| fields::exact_mark(mark).map(erase_mark).ok_or_else(missing)), "an exact erase mark of a row")?;
    if !lineage_mask_step::has_marks(through.is_some(), exact.len()) { return Err(missing()); }
    let table = rtdb_storage_encoding::id::TableRef::new(schema.ok_or_else(missing)?, table.ok_or_else(missing)?);
    let row = row.as_deref().and_then(lineage_mask_step::identifier).ok_or_else(missing)?;
    let issuer_slot = issuer_slot.ok_or_else(missing)?;
    Ok(((issuer_slot, table, rtdb_storage_encoding::id::Iid(row)), InheritedEraseMarks { through, exact }))
}

const MISSING_ROW_EVIDENCE: &str = "A lineage mask row requires every field of its evidence";

fn masked_row_of_proto(row: proto::MaskedRowEntry) -> Result<MaskedRow> {
    let missing = || invalid(MISSING_ROW_EVIDENCE);
    let MaskedFields { schema, table, generation, place, cell, row, version, deadline, projections, groups: stored } = fields::masked_row(row);
    let place = place.ok_or_else(missing)?;
    let projections = projections.into_iter().map(|bytes| bytes.try_into().map_err(|_| missing())).collect::<Result<Vec<[u8; 32]>>>()?;
    let groups = masked_groups(stored, &projections, &place)?;
    let version = erase_mark(version.ok_or_else(missing)?);
    Ok(MaskedRow {
        table: rtdb_storage_encoding::id::TableRef::new(schema.ok_or_else(missing)?, table.ok_or_else(missing)?),
        generation: generation.ok_or_else(missing)?,
        place,
        cell: cell.map_or(rtdb_domain::cell::Cell::Home, rtdb_domain::cell::Cell::At),
        row: row.as_deref().and_then(lineage_mask_step::identifier).ok_or_else(missing)?,
        version,
        deadline,
        projections,
        groups,
    })
}

fn masked_groups(stored: Vec<proto::MaskedGroupEntry>, projections: &[[u8; 32]], place: &[u8]) -> Result<Vec<MaskedGroup>> {
    let missing = || invalid(MISSING_ROW_EVIDENCE);
    let mut groups: Vec<MaskedGroup> = Vec::with_capacity(stored.len());
    for entry in stored {
        let projection: [u8; 32] = entry.projection.ok_or_else(missing)?.try_into().map_err(|_| missing())?;
        let sums = entry.sums_i128.into_iter()
            .map(|sum| <[u8; 16]>::try_from(sum).map(i128::from_be_bytes).map_err(|_| missing()))
            .collect::<Result<Vec<_>>>()?;
        let group = rtdb_index::kept_total::KeptGroup::new(entry.ordered_group.ok_or_else(missing)?, sums).ok_or_else(missing)?;
        // A group is one of the row's own projections, once, at the row's own place.
        if !lineage_mask_w50_step::accept_group(
            projections.contains(&projection),
            groups.iter().any(|held| held.projection == projection),
            rtdb_storage_encoding::index_key::split_ordered_component(group.key()).is_some_and(|(at, _)| at == place),
        ) {
            return Err(invalid("A lineage mask row's group must be one of its projections, once, at its place"));
        }
        groups.push(MaskedGroup { projection, expiry_folded: entry.expiry_folded.ok_or_else(missing)?, group });
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lineage_mask_round_trips_and_refuses_invalid_evidence() {
        let mask = LineageMask {
            erases: vec![(DatabaseId([1; 16]), Version(5)), (DatabaseId([2; 16]), Version(9))],
            rows: vec![MaskedRow {
                table: rtdb_storage_encoding::id::TableRef::new("app", "rows"), generation: 2, place: b"eu".to_vec(), cell: rtdb_domain::cell::Cell::At(7),
                row: [3; 16], version: rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(90), version: 8, ordinal: 1 }, deadline: Some(500), projections: vec![[7; 32], [8; 32]],
                groups: vec![MaskedGroup {
                    projection: [8; 32], expiry_folded: true,
                    group: rtdb_index::kept_total::KeptGroup::new(rtdb_storage_encoding::index_key::ordered_component(b"eu"), vec![i128::MIN, 5]).unwrap(),
                }],
            }],
            subjects: MaskedTextSubjects::from([
                ((0, rtdb_storage_encoding::id::TableRef::new("app", "rows"), rtdb_storage_encoding::id::Iid([3; 16])), InheritedEraseMarks {
                    through: Some(rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(80), version: 0, ordinal: 2 }),
                    exact: std::collections::BTreeSet::from([rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(95), version: 0, ordinal: 4 }]),
                }),
                ((1, rtdb_storage_encoding::id::TableRef::new("app", "rows"), rtdb_storage_encoding::id::Iid([3; 16])), InheritedEraseMarks {
                    through: None,
                    exact: std::collections::BTreeSet::from([rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(96), version: 0, ordinal: 1 }]),
                }),
            ]),
        };
        assert_eq!(LineageMask::try_decode(&mask.encode().unwrap()).unwrap(), mask);
        assert!(LineageMask { erases: Vec::new(), rows: Vec::new(), subjects: Default::default() }.encode().is_err());
        assert!(LineageMask::try_decode(&proto::LineageMask { erases: Vec::new(), ..Default::default() }.encode_to_vec()).is_err());
        // A subject that marks nothing, or names one row twice, is no record.
        let mut empty = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        empty.subjects[0].through_time = None;
        empty.subjects[0].through_ordinal = None;
        empty.subjects[0].exact.clear();
        empty.subjects[0].exact_count = Some(0);
        assert!(LineageMask::try_decode(&empty.encode_to_vec()).is_err());
        let mut twice = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        twice.subjects.push(twice.subjects[0].clone());
        twice.subjects_count = Some(3);
        assert!(LineageMask::try_decode(&twice.encode_to_vec()).is_err());
        let mut marked = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        let mark = marked.subjects[0].exact[0].clone();
        marked.subjects[0].exact.push(mark);
        marked.subjects[0].exact_count = Some(2);
        assert!(LineageMask::try_decode(&marked.encode_to_vec()).is_err(), "one exact mark named twice");
        // A list that got lost is not an empty one.
        let mut lost = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        lost.subjects[0].exact.clear();
        assert!(LineageMask::try_decode(&lost.encode_to_vec()).is_err());
        let mut lost = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        lost.subjects.clear();
        assert!(LineageMask::try_decode(&lost.encode_to_vec()).is_err());
        let mut lost = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        lost.rows.clear();
        assert!(LineageMask::try_decode(&lost.encode_to_vec()).is_err());
        let mut issuer = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        issuer.subjects[0].issuer_slot = None;
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        issuer.subjects[0].issuer_slot = Some(2);
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        issuer.subjects[0].issuer_slot = Some(0);
        issuer.subjects[0].through_version = Some(6);
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        // SHARD-v2 R44: a group names one of its row's projections, once, at the row's own place.
        let regroup = |edit: &dyn Fn(&mut proto::MaskedGroupEntry)| {
            let mut frame = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
            edit(&mut frame.rows[0].groups[0]);
            LineageMask::try_decode(&frame.encode_to_vec())
        };
        assert!(regroup(&|group| group.projection = Some(vec![9; 32])).is_err(), "a group of no projection of the row");
        assert!(regroup(&|group| group.ordered_group = Some(rtdb_storage_encoding::index_key::ordered_component(b"us"))).is_err(), "a group at another place");
        assert!(regroup(&|group| { group.sums_i128[0].pop(); }).is_err(), "a coefficient of another width");
        let mut doubled = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        let duplicate = doubled.rows[0].groups[0].clone();
        doubled.rows[0].groups.push(duplicate);
        assert!(LineageMask::try_decode(&doubled.encode_to_vec()).is_err(), "one projection grouped twice");
    }
}
