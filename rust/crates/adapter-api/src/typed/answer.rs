use rtdb_typed::{query::RankedPage, read::{AdapterOrigin, AdapterRow, TypedAnswer}};
use tonic::Status;

use super::{self as typed_wire, proto, rows as typed_rows};

/// One query's answer on the wire: its rows as one Arrow stream under the table's definition, each with its origin
/// and, ranked, its score.
pub fn answer_to_wire(
    answer: &TypedAnswer, witness: Option<&[u8]>, section_resume: Option<proto::SectionCursor>,
) -> Result<proto::Answer, Status> {
    use proto::answer::{Answer as Wire, Groups, Rows, SectionPage, Total, section_page};
    use rtdb_typed::query::{AggregateFragment, Answer, MeasureFragment};

    let rows_to_wire = |rows: &[AdapterRow], resume: Option<&rtdb_typed::filter::Keyset>| {
        let (rows, extras): (Vec<_>, Vec<_>) = rows.iter().map(|(row, origin)| (row.clone(), read_extra(origin, None))).unzip();
        Ok::<_, Status>(Rows {
            arrow_ipc: typed_rows::encode(&answer.def, &rows, Some(typed_rows::ReadExtras::Rows(&extras)))?,
            resume: resume.map(typed_wire::keyset_to_wire),
            ranked_resume: None,
            footprint: answer.section_footprint.as_ref().map(|footprint| typed_wire::footprint_to_wire(footprint, witness)),
        })
    };
    let wire = match &answer.answer {
        Answer::Rows { rows, resume } => Wire::Rows(rows_to_wire(rows, resume.as_ref())?),
        Answer::SectionRows { rows, .. } => Wire::SectionPage(SectionPage {
            fragment: Some(section_page::Fragment::Rows(rows_to_wire(rows, None)?)), resume: section_resume,
        }),
        Answer::Count(count) => Wire::Count(*count),
        Answer::Groups(groups) => Wire::Groups(Groups { groups: groups.iter().map(typed_wire::group_to_wire).collect() }),
        Answer::SectionAggregate { fragment, .. } => {
            let fragment = match fragment {
                AggregateFragment::Count(count) => section_page::Fragment::Count(*count),
                AggregateFragment::Groups(groups) => section_page::Fragment::Groups(section_page::Groups {
                    groups: groups.iter().map(|group| section_page::Group {
                        key: group.key.iter().map(typed_wire::value_to_wire).collect(),
                        measures: group.measures.iter().map(|measure| {
                            use section_page::measure::Contribution;
                            let contribution = match measure {
                                MeasureFragment::Value(value) => Contribution::Value(typed_wire::value_to_wire(value)),
                                MeasureFragment::IntegerSum(sum) => Contribution::IntegerSum(sum.to_be_bytes().to_vec().into()),
                            };
                            section_page::Measure { contribution: Some(contribution) }
                        }).collect(),
                    }).collect(),
                }),
            };
            Wire::SectionPage(SectionPage { fragment: Some(fragment), resume: section_resume })
        }
        Answer::Total { count, sums } => Wire::Total(Total {
            count: *count,
            sums: sums.iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
        }),
        Answer::Ranked(page) => Wire::Ranked(Rows {
            arrow_ipc: ranked_ipc(&answer.def, page)?,
            resume: None,
            ranked_resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(typed_wire::footprint_to_wire(&page.footprint, witness)),
        }),
        Answer::Nearest { page, served } => Wire::Nearest(proto::answer::Nearest {
            arrow_ipc: ranked_ipc(&answer.def, page)?,
            resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(typed_wire::footprint_to_wire(&page.footprint, witness)),
            served: Some(typed_wire::vector_served_to_wire(served)),
        }),
        Answer::Fused { page, served } => Wire::Fused(proto::answer::Fused {
            arrow_ipc: fused_ipc(&answer.def, page)?,
            resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(typed_wire::footprint_to_wire(&page.footprint, witness)),
            vector_served: Some(typed_wire::vector_served_to_wire(served)),
        }),
    };
    Ok(proto::Answer {
        answer: Some(wire),
        summary_footprint: match &answer.answer {
            Answer::Count(_) | Answer::Groups(_) | Answer::SectionAggregate { .. } | Answer::Total { .. } =>
                answer.section_footprint.as_ref().map(|footprint| typed_wire::footprint_to_wire(footprint, witness)),
            _ => None,
        },
    })
}

fn read_extra(origin: &AdapterOrigin, score: Option<f64>) -> typed_rows::ReadExtra {
    let (origin, origin_database) = match origin {
        AdapterOrigin::Committed { database, position } => (*position, *database),
        AdapterOrigin::Staged => (0, None),
    };
    typed_rows::ReadExtra { origin, origin_database, score, ranks: Default::default() }
}

fn ranked_ipc(def: &rtdb_typed::model::TableDef, page: &RankedPage<AdapterRow>) -> Result<bytes::Bytes, Status> {
    let (rows, extras): (Vec<_>, Vec<_>) =
        page.rows.iter().map(|((row, origin), score)| (row.clone(), read_extra(origin, Some(score.0)))).unzip();
    typed_rows::encode(def, &rows, Some(typed_rows::ReadExtras::Ranked(&extras)))
}

fn fused_ipc(
    def: &rtdb_typed::model::TableDef, page: &RankedPage<rtdb_typed::query::FusedHit<AdapterRow>>,
) -> Result<bytes::Bytes, Status> {
    let (rows, extras): (Vec<_>, Vec<_>) = page.rows.iter().map(|(hit, score)| {
        let (row, origin) = &hit.row;
        (row.clone(), typed_rows::ReadExtra { ranks: hit.ranks, ..read_extra(origin, Some(score.0)) })
    }).unzip();
    typed_rows::encode(def, &rows, Some(typed_rows::ReadExtras::Fused(&extras)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use rtdb_typed::model::{TableDef, TableName};

    use super::*;

    #[test]
    fn an_empty_nearest_answer_preserves_its_score_schema_and_served_metadata() {
        use arrow_ipc::reader::StreamReader;
        use arrow_schema::DataType;
        use rtdb_typed::{model::F64, query::{Answer, Nearness, ReadFootprint, VectorServed}};
        use std::{collections::BTreeSet, io::Cursor};

        let table = TableName::new("app", "items").unwrap();
        let answer = TypedAnswer {
            visibility_column: None,
            def: TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false },
            answer: Answer::Nearest {
                page: RankedPage {
                    rows: Vec::new(), resume: None,
                    footprint: ReadFootprint { table, places: BTreeSet::from([b"home".to_vec()]), families: BTreeSet::new(), derived: None },
                },
                served: VectorServed { mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 0 },
            },
            section_footprint: None,
        };
        let Some(proto::answer::Answer::Nearest(wire)) = answer_to_wire(&answer, None, None).unwrap().answer else {
            panic!("expected nearest answer");
        };
        let served = wire.served.unwrap();
        assert_eq!(served.mode(), proto::vector_served::Mode::Exact);
        assert_eq!((served.recall_target, served.exact, served.bound, served.examined), (1.0, true, 2.0, 0));
        assert_eq!(wire.footprint.unwrap().places, [bytes::Bytes::from_static(b"home")]);
        let reader = StreamReader::try_new(Cursor::new(wire.arrow_ipc), None).unwrap();
        assert_eq!(reader.schema().field_with_name(typed_rows::SCORE).unwrap().data_type(), &DataType::Float64);
        assert_eq!(reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>(), 0);
    }

    #[test]
    fn fused_arrow_rows_carry_nullable_component_ranks() {
        use arrow_array::UInt32Array;
        use arrow_ipc::reader::StreamReader;
        use rtdb_typed::{model::{F64, Row, ValidTime}, query::{ComponentRanks, FusedHit, ReadFootprint}};
        use std::{collections::BTreeSet, io::Cursor};

        let table = TableName::new("app", "items").unwrap();
        let def = TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false };
        let hit = |id, ranks| (FusedHit { row: (Row {
            id: vec![id], place: b"home".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS,
            expires: None, columns: BTreeMap::new(),
        }, AdapterOrigin::Staged), ranks }, F64(0.01));
        let mut page = RankedPage {
            rows: vec![
                hit(1, ComponentRanks { text: Some(1), vector: Some(2) }),
                hit(2, ComponentRanks { text: None, vector: Some(1) }),
            ],
            resume: None,
            footprint: ReadFootprint { table, places: BTreeSet::new(), families: BTreeSet::new(), derived: None },
        };
        let ipc = fused_ipc(&def, &page).unwrap();
        let batch = StreamReader::try_new(Cursor::new(ipc), None).unwrap().next().unwrap().unwrap();
        let ranks = |name| batch.column_by_name(name).unwrap().as_any().downcast_ref::<UInt32Array>().unwrap().iter().collect::<Vec<_>>();
        assert_eq!(ranks(typed_rows::TEXT_RANK), [Some(1), None]);
        assert_eq!(ranks(typed_rows::VECTOR_RANK), [Some(2), Some(1)]);

        page.rows.clear();
        let ipc = fused_ipc(&def, &page).unwrap();
        let reader = StreamReader::try_new(Cursor::new(ipc), None).unwrap();
        assert_eq!(reader.schema().field_with_name(typed_rows::TEXT_RANK).unwrap().data_type(), &arrow_schema::DataType::UInt32);
        assert_eq!(reader.schema().field_with_name(typed_rows::VECTOR_RANK).unwrap().data_type(), &arrow_schema::DataType::UInt32);
    }

}
