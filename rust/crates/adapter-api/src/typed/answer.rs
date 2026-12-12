use bytes::Bytes;
use prost::Message as _;
use rtdb_typed::{
    count_contributors::{self, Contributor, Occurrence, Page},
    model::{F64, TableDef},
    query::{
        AggregateFragment, Answer, FusedHit, Group, GroupFragment, MeasureFragment, Nearness,
        RankedPage, ReadFootprint, VectorServed,
    },
    read::{AdapterOrigin, AdapterRow, TypedAnswer},
};
use tonic::Status;

use crate::typed as typed_wire;
use super::{SealedSectionCursor, invalid, proto, rows as typed_rows};

/// One answer with its sealed continuations, witness and recorded answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedAnswer {
    pub answer: Answer<AdapterRow, SealedSectionCursor, Bytes>,
    pub section_footprint: Option<ReadFootprint<Bytes>>,
    /// Opaque evidence for `Guard::Answer`, issued by the database that answered the read.
    pub recorded_answer: Option<Bytes>,
    pub answer_recipe: Bytes,
    pub count_contributors: Option<Page>,
}

/// Encode an answer with its already sealed continuations and dependencies.
pub fn answer_to_wire(def: &TableDef, answer: &DecodedAnswer) -> Result<proto::Answer, Status> {
    let mut wire = encode_answer(
        def,
        &answer.answer,
        answer.section_footprint.as_ref(),
        answer.recorded_answer.clone().unwrap_or_default(),
        answer.answer_recipe.clone(),
        |footprint| typed_wire::footprint_to_wire(footprint, footprint.derived.as_deref()),
        |cursor| Ok(cursor.to_wire()),
    )?;
    wire.count_contributors = answer.count_contributors.as_ref().map(contributors_to_wire).transpose()?;
    Ok(wire)
}

/// Encode an engine answer using the tokens issued by the database that answered it.
pub fn sealed_answer_to_wire(
    answer: &TypedAnswer,
    witness: Option<&[u8]>,
    section_resume: Option<proto::SectionCursor>,
) -> Result<proto::Answer, Status> {
    let sealed = section_resume
        .as_ref()
        .map(SealedSectionCursor::from_wire)
        .transpose()?;
    let mut wire = encode_answer(
        &answer.def,
        &answer.answer,
        answer.section_footprint.as_ref(),
        Bytes::new(),
        Bytes::new(),
        |footprint| typed_wire::footprint_to_wire(footprint, witness),
        |cursor| {
            sealed
                .as_ref()
                .filter(|sealed| sealed.cut() == cursor.cut)
                .map(SealedSectionCursor::to_wire)
                .ok_or_else(|| invalid("a section answer requires its authenticated continuation"))
        },
    )?;
    wire.count_contributors = answer.count_contributors.as_ref().map(contributors_to_wire).transpose()?;
    Ok(wire)
}

fn encode_answer<C, D>(
    def: &TableDef,
    answer: &Answer<AdapterRow, C, D>,
    section_footprint: Option<&ReadFootprint<D>>,
    recorded_answer: Bytes,
    answer_recipe: Bytes,
    footprint: impl Fn(&ReadFootprint<D>) -> proto::ReadFootprint,
    section_cursor: impl Fn(&C) -> Result<proto::SectionCursor, Status>,
) -> Result<proto::Answer, Status> {
    use proto::answer::{Answer as Wire, Groups, Rows, SectionPage, Total, section_page};

    let rows_to_wire = |rows: &[AdapterRow], resume: Option<&rtdb_typed::filter::Keyset>| {
        let (rows, extras): (Vec<_>, Vec<_>) = rows
            .iter()
            .map(|(row, origin)| (row.clone(), read_extra(origin, None)))
            .unzip();
        Ok::<_, Status>(Rows {
            arrow_ipc: typed_rows::encode(def, &rows, Some(typed_rows::ReadExtras::Rows(&extras)))?,
            resume: resume.map(typed_wire::keyset_to_wire),
            ranked_resume: None,
            footprint: section_footprint.map(&footprint),
        })
    };
    let wire = match answer {
        Answer::Rows { rows, resume } => Wire::Rows(rows_to_wire(rows, resume.as_ref())?),
        Answer::SectionRows { rows, resume } => Wire::SectionPage(SectionPage {
            fragment: Some(section_page::Fragment::Rows(rows_to_wire(rows, None)?)),
            resume: Some(section_cursor(resume)?),
        }),
        Answer::Count(count) => Wire::Count(*count),
        Answer::EmptyRange { first_occupied } => Wire::EmptyRange(proto::answer::EmptyRange {
            first_occupied: first_occupied.map(|version| version.0),
        }),
        Answer::Groups(groups) => Wire::Groups(Groups {
            groups: groups.iter().map(typed_wire::group_to_wire).collect(),
        }),
        Answer::SectionAggregate { fragment, resume } => {
            let fragment = match fragment {
                AggregateFragment::Count(count) => section_page::Fragment::Count(*count),
                AggregateFragment::Groups(groups) => {
                    section_page::Fragment::Groups(section_page::Groups {
                        groups: groups
                            .iter()
                            .map(|group| section_page::Group {
                                key: group.key.iter().map(typed_wire::value_to_wire).collect(),
                                measures: group
                                    .measures
                                    .iter()
                                    .map(|measure| {
                                        use section_page::measure::Contribution;
                                        let contribution = match measure {
                                            MeasureFragment::Value(value) => Contribution::Value(
                                                typed_wire::value_to_wire(value),
                                            ),
                                            MeasureFragment::IntegerSum(sum) => {
                                                Contribution::IntegerSum(
                                                    sum.to_be_bytes().to_vec().into(),
                                                )
                                            }
                                        };
                                        section_page::Measure {
                                            contribution: Some(contribution),
                                        }
                                    })
                                    .collect(),
                            })
                            .collect(),
                    })
                }
            };
            Wire::SectionPage(SectionPage {
                fragment: Some(fragment),
                resume: resume.as_ref().map(&section_cursor).transpose()?,
            })
        }
        Answer::Total { count, sums } => Wire::Total(Total {
            count: *count,
            sums: sums.iter().map(|sum| sum.to_be_bytes().to_vec().into()).collect(),
        }),
        Answer::Ranked(page) => Wire::Ranked(Rows {
            arrow_ipc: ranked_ipc(def, page)?,
            resume: None,
            ranked_resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(footprint(&page.footprint)),
        }),
        Answer::Nearest { page, served } => Wire::Nearest(proto::answer::Nearest {
            arrow_ipc: ranked_ipc(def, page)?,
            resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(footprint(&page.footprint)),
            served: Some(typed_wire::vector_served_to_wire(served)),
        }),
        Answer::Described(answer) => Wire::Described(typed_wire::described_to_wire(answer)),
        Answer::Fused { page, served } => Wire::Fused(proto::answer::Fused {
            arrow_ipc: fused_ipc(def, page)?,
            resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(footprint(&page.footprint)),
            vector_served: Some(typed_wire::vector_served_to_wire(served)),
        }),
    };
    Ok(proto::Answer {
        answer: Some(wire),
        recorded_answer,
        answer_recipe,
        count_contributors: None,
        summary_footprint: match answer {
            Answer::Count(_)
            | Answer::EmptyRange { .. }
            | Answer::Groups(_)
            | Answer::SectionAggregate { .. }
            | Answer::Total { .. } => section_footprint.map(&footprint),
            _ => None,
        },
    })
}

fn read_extra(origin: &AdapterOrigin, score: Option<f64>) -> typed_rows::ReadExtra {
    let (origin, origin_database) = match origin {
        AdapterOrigin::Committed { database, position } => (*position, *database),
        AdapterOrigin::Staged => (0, None),
    };
    typed_rows::ReadExtra {
        origin,
        origin_database,
        score,
        ranks: Default::default(),
    }
}

fn ranked_ipc<D>(def: &TableDef, page: &RankedPage<AdapterRow, D>) -> Result<bytes::Bytes, Status> {
    let (rows, extras): (Vec<_>, Vec<_>) = page
        .rows
        .iter()
        .map(|((row, origin), score)| (row.clone(), read_extra(origin, Some(score.0))))
        .unzip();
    typed_rows::encode(def, &rows, Some(typed_rows::ReadExtras::Ranked(&extras)))
}

fn fused_ipc<D>(
    def: &TableDef,
    page: &RankedPage<FusedHit<AdapterRow>, D>,
) -> Result<bytes::Bytes, Status> {
    let (rows, extras): (Vec<_>, Vec<_>) = page
        .rows
        .iter()
        .map(|(hit, score)| {
            let (row, origin) = &hit.row;
            (
                row.clone(),
                typed_rows::ReadExtra {
                    ranks: hit.ranks,
                    ..read_extra(origin, Some(score.0))
                },
            )
        })
        .unzip();
    typed_rows::encode(def, &rows, Some(typed_rows::ReadExtras::Fused(&extras)))
}

/// Decode one typed query reply under the table definition from its read page.
pub fn answer(def: &TableDef, wire: &proto::Answer) -> Result<DecodedAnswer, Status> {
    use proto::answer::{Answer as Wire, section_page::Fragment};

    let summary = wire.summary_footprint.as_ref();
    let mut section_footprint = summary.map(footprint_from_wire).transpose()?;
    let answer = match wire
        .answer
        .as_ref()
        .ok_or_else(|| invalid("missing typed answer"))?
    {
        Wire::Described(described) => {
            if summary.is_some() || !wire.recorded_answer.is_empty() {
                return Err(invalid("Describe carries schema and coverage"));
            }
            Answer::Described(typed_wire::described(described)?)
        }
        Wire::Rows(rows) => {
            section_footprint = ordered_footprint(rows, summary)?;
            Answer::Rows {
                rows: ordered_rows(def, rows)?,
                resume: rows.resume.as_ref().map(typed_wire::keyset).transpose()?,
            }
        }
        Wire::SectionPage(page) => {
            let resume = page
                .resume
                .as_ref()
                .map(SealedSectionCursor::from_wire)
                .transpose()?;
            match page
                .fragment
                .as_ref()
                .ok_or_else(|| invalid("missing section fragment"))?
            {
                Fragment::Rows(rows) => {
                    section_footprint = ordered_footprint(rows, summary)?;
                    if rows.resume.is_some() {
                        return Err(invalid("section rows cannot carry a row keyset"));
                    }
                    Answer::SectionRows {
                        rows: ordered_rows(def, rows)?,
                        resume: resume
                            .ok_or_else(|| invalid("section rows require a continuation"))?,
                    }
                }
                Fragment::Count(count) => Answer::SectionAggregate {
                    fragment: AggregateFragment::Count(*count),
                    resume,
                },
                Fragment::Groups(groups) => Answer::SectionAggregate {
                    fragment: AggregateFragment::Groups(
                        groups
                            .groups
                            .iter()
                            .map(section_group)
                            .collect::<Result<_, _>>()?,
                    ),
                    resume,
                },
            }
        }
        Wire::FamilySubjects(_) => return Err(invalid("a family subject page has its own reply shape")),
        Wire::Count(count) => Answer::Count(*count),
        Wire::EmptyRange(range) => Answer::EmptyRange {
            first_occupied: range.first_occupied.map(rtdb_value::coord::Version),
        },
        Wire::Groups(groups) => Answer::Groups(
            groups
                .groups
                .iter()
                .map(|group| {
                    Ok(Group {
                        key: values(&group.key)?,
                        measures: values(&group.measures)?,
                    })
                })
                .collect::<Result<_, Status>>()?,
        ),
        Wire::Total(total) => Answer::Total {
            count: total.count,
            sums: total
                .sums
                .iter()
                .map(|sum| integer_sum(sum))
                .collect::<Result<_, _>>()?,
        },
        Wire::Ranked(rows) => {
            if rows.resume.is_some() || summary.is_some() {
                return Err(invalid("a ranked answer carries only ranked read evidence"));
            }
            Answer::Ranked(ranked_page(
                def,
                &rows.arrow_ipc,
                rows.ranked_resume.as_ref(),
                rows.footprint.as_ref(),
            )?)
        }
        Wire::Nearest(nearest) => {
            if summary.is_some() {
                return Err(invalid(
                    "a nearest answer carries only ranked read evidence",
                ));
            }
            Answer::Nearest {
                page: ranked_page(
                    def,
                    &nearest.arrow_ipc,
                    nearest.resume.as_ref(),
                    nearest.footprint.as_ref(),
                )?,
                served: vector_served(nearest.served.as_ref())?,
            }
        }
        Wire::Fused(fused) => {
            if summary.is_some() {
                return Err(invalid("a fused answer carries only ranked read evidence"));
            }
            let rows =
                typed_rows::decode_read(def, &fused.arrow_ipc, typed_rows::ReadLayout::Fused)?;
            Answer::Fused {
                page: RankedPage {
                    rows: rows
                        .into_iter()
                        .map(|(row, extra)| {
                            Ok((
                                FusedHit {
                                    row: (row, origin(&extra)),
                                    ranks: extra.ranks,
                                },
                                rank_score(&extra)?,
                            ))
                        })
                        .collect::<Result<_, Status>>()?,
                    resume: fused
                        .resume
                        .as_ref()
                        .map(typed_wire::ranked_cursor)
                        .transpose()?,
                    footprint: ranked_footprint(fused.footprint.as_ref())?,
                },
                served: vector_served(fused.vector_served.as_ref())?,
            }
        }
    };
    if let Answer::EmptyRange { first_occupied } = &answer {
        let witnessed = section_footprint.as_ref().is_some_and(|footprint| footprint.derived.is_some());
        if first_occupied.is_none() != witnessed || *first_occupied == Some(rtdb_value::coord::Version(0)) {
            return Err(invalid("An empty-range answer requires its derived witness exactly when it reports absence"));
        }
    }
    if !matches!(&answer, Answer::Count(_))
        && section_footprint.as_ref().is_some_and(|footprint| footprint.count_contributor_digest.is_some())
    {
        return Err(invalid("a contributor digest belongs to a complete count"));
    }
    if !matches!(&answer, Answer::Groups(_) | Answer::Total { .. })
        && section_footprint.as_ref().is_some_and(|footprint| footprint.aggregate_contributor_digest.is_some())
    {
        return Err(invalid("an aggregate contributor digest belongs to complete Groups or Total"));
    }
    if wire.count_contributors.is_some()
        && !matches!(&answer, Answer::Count(_) | Answer::SectionAggregate { fragment: AggregateFragment::Count(_), .. })
    {
        return Err(invalid("contributor evidence belongs to a Count"));
    }
    let count_contributors = wire.count_contributors.as_ref().map(contributors_from_wire).transpose()?;
    Ok(DecodedAnswer {
        answer,
        section_footprint,
        recorded_answer: (!wire.recorded_answer.is_empty()).then(|| wire.recorded_answer.clone()),
        answer_recipe: wire.answer_recipe.clone(),
        count_contributors,
    })
}

fn contributors_to_wire(page: &Page) -> Result<proto::CountContributorPage, Status> {
    use proto::count_contributor_page as wire;

    let page = proto::CountContributorPage {
        contributors: page.contributors.iter().map(|contributor| wire::Contributor {
            id: Bytes::copy_from_slice(&contributor.id),
            place: Bytes::copy_from_slice(&contributor.place),
            label: contributor.label.as_deref().map(Bytes::copy_from_slice),
            units: contributor.units.iter().map(|unit| Bytes::copy_from_slice(unit)).collect(),
            valid_from_micros: contributor.valid.from,
            valid_to_micros: contributor.valid.to,
            columns: contributor.columns.iter().map(|(name, value)| proto::typed_value::Field {
                name: name.clone(), value: Some(typed_wire::value_to_wire(value)),
            }).collect(),
            occurrence: contributor.occurrence.as_ref().map(|occurrence| {
                let mut version = Vec::new();
                occurrence.version.encode(&mut version);
                wire::Occurrence {
                    database_id: occurrence.database.map(|id| Bytes::copy_from_slice(&id)),
                    position: occurrence.position,
                    version: version.into(),
                }
            }),
        }).collect(),
        next_offset: page.next_offset,
    };
    check_contributor_page(&page)?;
    Ok(page)
}

fn check_contributor_page(page: &proto::CountContributorPage) -> Result<(), Status> {
    if page.contributors.len() > count_contributors::PAGE_OCCURRENCES || page.encoded_len() > count_contributors::PAGE_BYTES {
        return Err(invalid("count contributor page exceeds its bound"));
    }
    Ok(())
}

fn contributors_from_wire(page: &proto::CountContributorPage) -> Result<Page, Status> {
    use rtdb_index::projection::VersionId;

    check_contributor_page(page)?;
    let contributors = page.contributors.iter().map(|contributor| {
        let valid = rtdb_typed::model::ValidTime::new(contributor.valid_from_micros, contributor.valid_to_micros)
            .ok_or_else(|| invalid("a contributor requires a nonempty valid interval"))?;
        let mut columns = std::collections::BTreeMap::new();
        for field in &contributor.columns {
            if columns.insert(field.name.clone(), typed_wire::value(field.value.as_ref())?).is_some() {
                return Err(invalid("duplicate contributor metadata field"));
            }
        }
        let occurrence = contributor.occurrence.as_ref().map(|occurrence| {
            let version = occurrence.version.as_ref().try_into().map_err(|_| invalid("invalid contributor version identity"))?;
            let database = occurrence.database_id.as_deref().map(|id| {
                id.try_into().map_err(|_| invalid("invalid contributor source database"))
            }).transpose()?;
            Ok::<_, Status>(Occurrence { version: VersionId::decode(version), database, position: occurrence.position })
        }).transpose()?;
        Ok(Contributor {
            id: contributor.id.to_vec(), place: contributor.place.to_vec(), label: contributor.label.as_deref().map(<[u8]>::to_vec),
            units: contributor.units.iter().map(|unit| unit.to_vec()).collect(), valid, columns, occurrence,
        })
    }).collect::<Result<_, Status>>()?;
    Ok(Page { contributors, next_offset: page.next_offset })
}

fn ordered_footprint(
    rows: &proto::answer::Rows,
    summary: Option<&proto::ReadFootprint>,
) -> Result<Option<ReadFootprint<Bytes>>, Status> {
    if summary.is_some() || rows.ranked_resume.is_some() {
        return Err(invalid(
            "an ordered answer carries only its ordered read evidence",
        ));
    }
    rows.footprint.as_ref().map(footprint_from_wire).transpose()
}

fn ordered_rows(def: &TableDef, rows: &proto::answer::Rows) -> Result<Vec<AdapterRow>, Status> {
    Ok(
        typed_rows::decode_read(def, &rows.arrow_ipc, typed_rows::ReadLayout::Rows)?
            .into_iter()
            .map(|(row, extra)| (row, origin(&extra)))
            .collect(),
    )
}

fn ranked_page(
    def: &TableDef,
    bytes: &[u8],
    resume: Option<&proto::RankedCursor>,
    footprint: Option<&proto::ReadFootprint>,
) -> Result<RankedPage<AdapterRow, Bytes>, Status> {
    let rows = typed_rows::decode_read(def, bytes, typed_rows::ReadLayout::Ranked)?;
    Ok(RankedPage {
        rows: rows
            .into_iter()
            .map(|(row, extra)| Ok(((row, origin(&extra)), rank_score(&extra)?)))
            .collect::<Result<_, Status>>()?,
        resume: resume.map(typed_wire::ranked_cursor).transpose()?,
        footprint: ranked_footprint(footprint)?,
    })
}

fn ranked_footprint(
    footprint: Option<&proto::ReadFootprint>,
) -> Result<ReadFootprint<Bytes>, Status> {
    let footprint = footprint_from_wire(footprint.ok_or_else(|| invalid("a ranked answer requires a footprint"))?)?;
    if footprint.aggregate_contributor_digest.is_some() {
        return Err(invalid("a ranked footprint cannot carry an aggregate contributor digest"));
    }
    Ok(footprint)
}

fn footprint_from_wire(footprint: &proto::ReadFootprint) -> Result<ReadFootprint<Bytes>, Status> {
    use proto::read_footprint::Dependency;
    let derived = match footprint.dependency.as_ref() {
        Some(Dependency::PlaceWide(_)) => None,
        Some(Dependency::Derived(sealed)) if !sealed.is_empty() => Some(sealed.clone()),
        _ => return Err(invalid("a read footprint requires a dependency")),
    };
    let count_contributor_digest = footprint.count_contributor_digest.as_deref().map(|digest| {
        if derived.is_none() {
            return Err(invalid("a count contributor digest requires an authenticated dependency"));
        }
        digest.try_into().map_err(|_| invalid("a count contributor digest must have 32 bytes"))
    }).transpose()?;
    let aggregate_contributor_digest = footprint.aggregate_contributor_digest.as_deref().map(|digest| {
        if derived.is_none() {
            return Err(invalid("an aggregate contributor digest requires an authenticated dependency"));
        }
        digest.try_into().map_err(|_| invalid("an aggregate contributor digest must have 32 bytes"))
    }).transpose()?;
    Ok(ReadFootprint {
        table: typed_wire::table(footprint.table.as_ref())?,
        places: footprint
            .places
            .iter()
            .map(|place| place.to_vec())
            .collect(),
        families: footprint
            .families
            .iter()
            .map(|family| family.to_vec())
            .collect(),
        derived,
        text_statistics_partition_limit: footprint.text_statistics_partition_limit,
        count_contributor_digest,
        aggregate_contributor_digest,
    })
}

fn vector_served(served: Option<&proto::VectorServed>) -> Result<VectorServed, Status> {
    use proto::vector_served::Mode;
    let served = served.ok_or_else(|| invalid("a vector answer requires the served mode"))?;
    let mode = match Mode::try_from(served.mode) {
        Ok(Mode::Exact) if served.recall_target == 1.0 => Nearness::Exact,
        Ok(Mode::Approximate) if served.recall_target > 0.0 && served.recall_target <= 1.0 => {
            Nearness::Approximate {
                recall: F64(served.recall_target),
            }
        }
        _ => {
            return Err(invalid(
                "a vector answer requires a recognized served mode and recall target",
            ));
        }
    };
    if !(0.0..=2.0).contains(&served.bound) {
        return Err(invalid(
            "an omitted-vector distance bound must lie in [0, 2]",
        ));
    }
    Ok(VectorServed {
        mode,
        exact: served.exact,
        bound: F64(served.bound),
        examined: served.examined,
    })
}

fn origin(extra: &typed_rows::ReadExtra) -> AdapterOrigin {
    match extra.origin {
        0 => AdapterOrigin::Staged,
        position => AdapterOrigin::Committed {
            database: extra.origin_database,
            position,
        },
    }
}

fn rank_score(extra: &typed_rows::ReadExtra) -> Result<F64, Status> {
    extra
        .score
        .map(F64)
        .ok_or_else(|| invalid("a ranked answer requires a score"))
}

fn values(values: &[proto::TypedValue]) -> Result<Vec<rtdb_typed::model::Value>, Status> {
    values
        .iter()
        .map(|value| typed_wire::value(Some(value)))
        .collect()
}

fn integer_sum(bytes: &[u8]) -> Result<i128, Status> {
    let integer = bytes
        .try_into()
        .map_err(|_| invalid("an integer sum must hold sixteen bytes"))?;
    Ok(i128::from_be_bytes(integer))
}

fn section_group(group: &proto::answer::section_page::Group) -> Result<GroupFragment, Status> {
    use proto::answer::section_page::measure::Contribution;
    Ok(GroupFragment {
        key: values(&group.key)?,
        measures: group
            .measures
            .iter()
            .map(|measure| {
                Ok(
                    match measure
                        .contribution
                        .as_ref()
                        .ok_or_else(|| invalid("a section measure requires a contribution"))?
                    {
                        Contribution::Value(value) => {
                            MeasureFragment::Value(typed_wire::value(Some(value))?)
                        }
                        Contribution::IntegerSum(sum) => {
                            MeasureFragment::IntegerSum(integer_sum(sum)?)
                        }
                    },
                )
            })
            .collect::<Result<_, Status>>()?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_typed::model::{TableDef, TableName};
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn an_empty_nearest_answer_preserves_its_score_schema_and_served_metadata() {
        use arrow_ipc::reader::StreamReader;
        use arrow_schema::DataType;
        use rtdb_typed::{
            model::F64,
            query::{Answer, Nearness, ReadFootprint, VectorServed},
        };
        use std::{collections::BTreeSet, io::Cursor};

        let table = TableName::new("app", "items").unwrap();
        let answer = TypedAnswer {
            visibility_column: None,
            uncovered_fields: BTreeSet::new(),
            def: TableDef {
                table: table.clone(),
                columns: Vec::new(),
                indexes: Vec::new(),
                valid_time: false,
                expires: false,
                place_by: None,
            },
            answer: Answer::Nearest {
                page: RankedPage {
                    rows: Vec::new(),
                    resume: None,
                    footprint: ReadFootprint {
                        table,
                        places: BTreeSet::from([b"home".to_vec()]),
                        families: BTreeSet::new(),
                        derived: None,
                        text_statistics_partition_limit: false,
                        count_contributor_digest: None,
                        aggregate_contributor_digest: None,
                    },
                },
                served: VectorServed {
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 0,
                },
            },
            section_footprint: None,
            row_erasure: None, count_contributors: None,
        };
        let Some(proto::answer::Answer::Nearest(wire)) =
            sealed_answer_to_wire(&answer, None, None).unwrap().answer
        else {
            panic!("expected nearest answer");
        };
        let served = wire.served.unwrap();
        assert_eq!(served.mode(), proto::vector_served::Mode::Exact);
        assert_eq!(
            (
                served.recall_target,
                served.exact,
                served.bound,
                served.examined
            ),
            (1.0, true, 2.0, 0)
        );
        assert_eq!(
            wire.footprint.unwrap().places,
            [bytes::Bytes::from_static(b"home")]
        );
        let reader = StreamReader::try_new(Cursor::new(wire.arrow_ipc), None).unwrap();
        assert_eq!(
            reader
                .schema()
                .field_with_name(typed_rows::SCORE)
                .unwrap()
                .data_type(),
            &DataType::Float64
        );
        assert_eq!(
            reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
            0
        );
    }

    #[test]
    fn fused_arrow_rows_carry_nullable_component_ranks() {
        use arrow_array::UInt32Array;
        use arrow_ipc::reader::StreamReader;
        use rtdb_typed::{
            model::{F64, Row, ValidTime},
            query::{ComponentRanks, FusedHit, ReadFootprint},
        };
        use std::{collections::BTreeSet, io::Cursor};

        let table = TableName::new("app", "items").unwrap();
        let def = TableDef {
            table: table.clone(),
            columns: Vec::new(),
            indexes: Vec::new(),
            valid_time: false,
            expires: false,
            place_by: None,
        };
        let hit = |id, ranks| {
            (
                FusedHit {
                    row: (
                        Row {
                            id: vec![id],
                            place: b"home".to_vec(),
                            units: BTreeSet::new(),
                            valid: ValidTime::ALWAYS,
                            expires: None,
                            columns: BTreeMap::new(),
                        },
                        AdapterOrigin::Staged,
                    ),
                    ranks,
                },
                F64(0.01),
            )
        };
        let mut page: RankedPage<FusedHit<AdapterRow>> = RankedPage {
            rows: vec![
                hit(
                    1,
                    ComponentRanks {
                        text: Some(1),
                        vector: Some(2),
                    },
                ),
                hit(
                    2,
                    ComponentRanks {
                        text: None,
                        vector: Some(1),
                    },
                ),
            ],
            resume: None,
            footprint: ReadFootprint {
                table,
                places: BTreeSet::new(),
                families: BTreeSet::new(),
                derived: None,
                text_statistics_partition_limit: false,
                count_contributor_digest: None,
                aggregate_contributor_digest: None,
            },
        };
        let ipc = fused_ipc(&def, &page).unwrap();
        let batch = StreamReader::try_new(Cursor::new(ipc), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let ranks = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(ranks(typed_rows::TEXT_RANK), [Some(1), None]);
        assert_eq!(ranks(typed_rows::VECTOR_RANK), [Some(2), Some(1)]);

        page.rows.clear();
        let ipc = fused_ipc(&def, &page).unwrap();
        let reader = StreamReader::try_new(Cursor::new(ipc), None).unwrap();
        assert_eq!(
            reader
                .schema()
                .field_with_name(typed_rows::TEXT_RANK)
                .unwrap()
                .data_type(),
            &arrow_schema::DataType::UInt32
        );
        assert_eq!(
            reader
                .schema()
                .field_with_name(typed_rows::VECTOR_RANK)
                .unwrap()
                .data_type(),
            &arrow_schema::DataType::UInt32
        );
    }
}
