use super::*;
use bytes::Bytes;
use rtdb_typed_model::{filter::ValidSelect, model::{ColumnDef, ColumnType, ValidMode}};

const DB: DatabaseId = DatabaseId([7; 16]);

fn count() -> (Query, proto::ReadPage) {
    let table = TableName::new("app", "docs").unwrap();
    let def = TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: ValidMode::None, expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    let answer = proto::Answer {
        answer: Some(Wire::Count(2)),
        summary_footprint: Some(proto::ReadFootprint {
            text_statistics_partition_limit: Some(false),
            text_scores_may_be_sampled: Some(false),
            table: Some(crate::typed::table_to_wire(&table)), partition_in: vec![Bytes::from_static(b"market")],
            dependency: Some(proto::read_footprint::Dependency::PartitionWide(proto::Empty {})),
            ..Default::default()
        }),
        ..Default::default()
    };
    let predicate = Predicate {
        table, partition_in: [b"market".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
    };
    (Query { predicate, shape: Shape::Count, staged: Default::default(), section_after: None }, proto::ReadPage {
        cut: Some(proto::Cut { database_id: Bytes::from_static(&[7; 16]), position: Some(4), time_micros: Some(5) }),
        complete: true, answers: vec![answer],
        definitions: vec![crate::typed::definition_to_wire(&def, None)], ..Default::default()
    })
}

fn admit(query: &Query, page: &proto::ReadPage, record: bool, after: Option<&SealedSectionCursor>) -> Result<(), Status> {
    let header = Page::admit(DB, ReadAt::Exact(4), [&query.predicate.table].into_iter(), record, false, page)?;
    header.answer(query, after, &page.answers[0])?.decode()?;
    Ok(())
}

#[test]
fn witnessed_time_needs_a_complete_head_opening_and_an_ordered_lower_bound() {
    let (_, mut page) = count();
    page.answers.clear();
    page.definitions.clear();
    let check = |page: &proto::ReadPage| Page::admit(DB, ReadAt::Head, std::iter::empty(), false, false, page).map(|_| ());
    for (lo, hi) in [(None, None), (Some(5), None), (Some(5), Some(5)), (Some(-1), Some(5))] {
        page.witnessed_lo_micros = lo;
        page.witnessed_hi_micros = hi;
        check(&page).unwrap();
    }
    for lo in [None, Some(6)] {
        page.witnessed_lo_micros = lo;
        assert_eq!(check(&page).unwrap_err().message(), "Invalid witnessed time interval");
    }
    page.complete = false;
    assert_eq!(check(&page).unwrap_err().message(), "Only a complete head opening can report witnessed time");
}

#[test]
fn count_requires_one_definition_matching_shape_cut_and_selection() {
    let (query, page) = count();
    admit(&query, &page, false, None).unwrap();
    let mut stale = page.clone();
    stale.cut.as_mut().unwrap().position = Some(3);
    let mut undated = page.clone();
    undated.cut.as_mut().unwrap().time_micros = None;
    let mut witnessed = page.clone();
    witnessed.witnessed_lo_micros = Some(5);
    let mut extra = page.clone();
    extra.definitions.push(page.definitions[0].clone());
    let mut missing = page.clone();
    missing.answers.clear();
    let mut replacement = page.clone();
    replacement.answers[0].answer = Some(Wire::Groups(Default::default()));
    let mut other = page;
    other.answers[0].summary_footprint.as_mut().unwrap().partition_in.clear();
    for invalid in [stale, undated, witnessed, extra, missing, replacement, other] {
        assert!(admit(&query, &invalid, false, None).is_err());
    }
}

#[test]
fn a_replayable_count_carries_both_handles_exactly_when_requested() {
    let (query, mut page) = count();
    assert!(admit(&query, &page, true, None).is_err());
    page.answers[0].recorded_answer = Bytes::from_static(b"held");
    assert!(admit(&query, &page, true, None).is_err());
    page.answers[0].answer_recipe = Bytes::from_static(b"operand");
    admit(&query, &page, true, None).unwrap();
    assert!(admit(&query, &page, false, None).is_err());
    let header = Page::admit(DB, ReadAt::Head, [&query.predicate.table].into_iter(), false, true, &page).unwrap();
    assert!(header.answer(&query, None, &page.answers[0]).is_err());
}

#[test]
fn both_ends_of_a_section_must_share_the_cut_and_progress() {
    let (query, mut page) = count();
    let mut prior = proto::SectionCursor { cut: page.cut.clone(), token: Bytes::from_static(b"prior") };
    let supplied = SealedSectionCursor::from_wire(&prior).unwrap();
    let next = proto::SectionCursor { token: Bytes::from_static(b"next"), ..prior.clone() };
    let fragment = |cursor| Wire::SectionPage(proto::answer::SectionPage {
        fragment: Some(Fragment::Count(1)), resume: Some(cursor),
    });
    page.answers[0].answer = Some(fragment(next));
    admit(&query, &page, false, Some(&supplied)).unwrap();
    page.answers[0].answer = Some(fragment(prior.clone()));
    assert!(admit(&query, &page, false, Some(&supplied)).is_err());
    prior.cut.as_mut().unwrap().time_micros = Some(6);
    let other = SealedSectionCursor::from_wire(&prior).unwrap();
    assert!(admit(&query, &page, false, Some(&other)).is_err());
    page.answers[0].answer = Some(fragment(prior));
    assert!(admit(&query, &page, false, None).is_err());
}

#[test]
fn split_fusion_checks_spatial_reports_and_recording() {
    use rtdb_typed_model::{model::F64, query::{FuseComponent, Projection, SpatialArea}};
    let (mut query, mut page) = count();
    let mut def = crate::typed::definition(&page.definitions[0]).unwrap().def;
    let mut predicate = query.predicate.clone();
    predicate.partition_in = [b"archive".to_vec()].into();
    query.shape = Shape::Fuse {
        components: vec![
            FuseComponent {
                predicate: query.predicate.clone(), project: Projection::All, weight: F64(1.0), staged: Default::default(),
                rank: FuseRank::Text { index: "words".into(), query: "fox".into() },
            },
            FuseComponent {
                predicate, project: Projection::All, weight: F64(1.0), staged: Default::default(),
                rank: FuseRank::Spatial { index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) } },
            },
        ],
        limit: 1, after: None,
    };
    let footprint = page.answers[0].summary_footprint.take().unwrap();
    let mut archive = footprint.clone();
    archive.partition_in = vec![Bytes::from_static(b"archive")];
    let mut fused = proto::answer::Fused {
        footprint: Some(footprint.clone()),
        components: vec![
            proto::answer::fused::Component {
                footprint: Some(footprint), truncated: Some(false),
                recorded_answer: Bytes::from_static(b"held"), answer_recipe: Bytes::from_static(b"recipe"),
                ..Default::default()
            },
            proto::answer::fused::Component { footprint: Some(archive), truncated: Some(false), ..Default::default() },
        ],
        ..Default::default()
    };
    page.answers[0].answer = Some(Wire::Fused(fused.clone()));
    assert!(admit(&query, &page, true, None).is_err());
    def.valid_mode = ValidMode::Period;
    page.definitions[0] = crate::typed::definition_to_wire(&def, None);
    assert!(admit(&query, &page, true, None).is_err());
    fused.components[1].recorded_answer = Bytes::from_static(b"held");
    fused.components[1].answer_recipe = Bytes::from_static(b"recipe");
    page.answers[0].answer = Some(Wire::Fused(fused.clone()));
    admit(&query, &page, true, None).unwrap();
    fused.components[1].served = Some(Default::default());
    page.answers[0].answer = Some(Wire::Fused(fused));
    assert!(admit(&query, &page, true, None).is_err());
}

#[test]
fn spatial_count_requires_a_spatial_field_in_the_answer_definition() {
    use rtdb_typed_model::{filter::Filter, model::F64, query::SpatialArea};
    let (mut query, mut page) = count();
    query.predicate.filter = Some(Filter::Spatial {
        column: "text".into(), area: SpatialArea::Near { lon: F64(1.0), lat: F64(2.0), radius_m: F64(3.0) },
    });
    assert!(admit(&query, &page, false, None).is_err());
    let def = TableDef {
        table: query.predicate.table.clone(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Point, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: ValidMode::None, expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    page.definitions = vec![crate::typed::definition_to_wire(&def, None)];
    admit(&query, &page, false, None).unwrap();
}
