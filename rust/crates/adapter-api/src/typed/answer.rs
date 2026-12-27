use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::{
    count_contributors::{self, Page},
    maintained::{RankedIndexVersion, TextCorpusMode, TextStatistics},
    model::{F64, TableDef},
    query::{
        AggregateFragment, Answer, ExpiryUnknown, FirstExpiry, FusedHit, Group, GroupFragment, MeasureFragment, Nearness,
        RankedPage, RankedPageMeta, ReadFootprint, TextServed, VectorRoute, VectorServed,
    },
    read::{AdapterOrigin, AdapterRow, ColumnarRows, TypedAnswer},
};
use rtdb_wire::status::Status;

use crate::{carried, status::field_refused, told::field::present, typed as typed_wire};
use super::{FootprintWitness, SealedSectionCursor, invalid, proto, rows as typed_rows};
#[path = "answer_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;
use answer_step as step;

/// One answer with its sealed continuations, witness and recorded answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedAnswer {
    pub answer: Answer<AdapterRow, SealedSectionCursor, Bytes>,
    pub section_footprint: Option<ReadFootprint<Bytes>>,
    /// Opaque evidence for `Guard::Answer`, issued by the database that answered the read.
    pub recorded_answer: Option<Bytes>,
    pub answer_recipe: Bytes,
    pub count_contributors: Option<Page>,
    /// Present when the answered Arrow stream carried `_system_from` (`PrimaryRows.include_system_from`).
    pub row_system_from: Option<Vec<Option<i64>>>,
    /// The read asked for no witness, so nothing here makes a guard or a watch, a footprint without a token included.
    pub unwitnessed: bool,
}

/// Encode an answer with its already sealed continuations and dependencies.
pub fn answer_to_wire(def: &TableDef, answer: &DecodedAnswer) -> Result<proto::Answer, Status> {
    let footprint = |footprint: &ReadFootprint<Bytes>| typed_wire::footprint_to_wire(footprint, match &footprint.derived {
        None if answer.unwitnessed => FootprintWitness::Unasked,
        derived => FootprintWitness::sealed(derived.as_deref()),
    });
    let mut wire = encode_answer(
        def,
        &answer.answer,
        answer.row_system_from.as_deref(),
        answer.section_footprint.as_ref(),
        answer.recorded_answer.clone().unwrap_or_default(),
        answer.answer_recipe.clone(),
        footprint,
        footprint,
        |cursor| Ok(cursor.to_wire()),
        None,
    )?;
    wire.count_contributors = answer.count_contributors.as_ref().map(contributors_to_wire).transpose()?;
    Ok(wire)
}

/// Encode an engine answer using the tokens issued by the database that answered it. `memory`, the budget of the read, pays for
/// the encoded rows until the reply is dropped.
pub fn sealed_answer_to_wire(
    answer: &TypedAnswer,
    witness: FootprintWitness<'_>,
    section_resume: Option<proto::SectionCursor>,
    memory: &Arc<MemoryBudget>,
) -> Result<proto::Answer, Status> {
    let sealed = section_resume
        .as_ref()
        .map(SealedSectionCursor::from_wire)
        .transpose()?;
    let mut wire = encode_answer(
        &answer.def,
        &answer.answer,
        answer.row_system_from.as_deref(),
        answer.section_footprint.as_ref(),
        Bytes::new(),
        Bytes::new(),
        |footprint| typed_wire::footprint_to_wire(footprint, witness),
        |footprint| typed_wire::footprint_to_wire(footprint, witness.of_component()),
        |cursor| {
            sealed
                .as_ref()
                .filter(|sealed| sealed.cut() == cursor.cut)
                .map(SealedSectionCursor::to_wire)
                .ok_or_else(|| invalid("a section answer requires its authenticated continuation"))
        },
        Some(memory),
    )?;
    wire.count_contributors = answer.count_contributors.as_ref().map(contributors_to_wire).transpose()?;
    Ok(wire)
}

/// Encode a zero-copy columnar row answer directly into `proto::Answer` without cloning `Row`s
/// or re-transposing through `typed_rows::encode`. `memory` is the budget of the read.
pub fn columnar_answer_to_wire(
    answer: &TypedAnswer,
    columnar: &ColumnarRows,
    witness: FootprintWitness<'_>,
    section_resume: Option<proto::SectionCursor>,
    memory: &Arc<MemoryBudget>,
) -> Result<proto::Answer, Status> {
    use proto::answer::{Answer as Wire, Rows, SectionPage, section_page};

    let footprint = answer
        .section_footprint
        .as_ref()
        .map(|fp| typed_wire::footprint_to_wire(fp, witness));
    let arrow_ipc = typed_rows::encode_batch(&columnar.batch, memory)?;
    let wire = match &answer.answer {
        Answer::Rows { .. } => Wire::Rows(Rows {
            arrow_ipc,
            resume: columnar.resume.as_ref().map(typed_wire::keyset_to_wire),
            ranked_resume: None,
            footprint,
            ranked_meta: None,
        }),
        Answer::SectionRows { resume, .. } => {
            let sealed = section_resume
                .as_ref()
                .map(SealedSectionCursor::from_wire)
                .transpose()?
                .filter(|sealed| sealed.cut() == resume.cut)
                .map(|sealed| sealed.to_wire())
                .ok_or_else(|| invalid("a section answer requires its authenticated continuation"))?;
            Wire::SectionPage(SectionPage {
                fragment: Some(section_page::Fragment::Rows(Rows {
                    arrow_ipc,
                    resume: None,
                    ranked_resume: None,
                    footprint,
                    ranked_meta: None,
                })),
                resume: Some(sealed),
            })
        }
        _ => return sealed_answer_to_wire(answer, witness, section_resume, memory),
    };
    Ok(proto::Answer {
        answer: Some(wire),
        recorded_answer: Bytes::new(),
        answer_recipe: Bytes::new(),
        count_contributors: None,
        summary_footprint: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn encode_answer<C, D>(
    def: &TableDef,
    answer: &Answer<AdapterRow, C, D>,
    row_system_from: Option<&[Option<i64>]>,
    section_footprint: Option<&ReadFootprint<D>>,
    recorded_answer: Bytes,
    answer_recipe: Bytes,
    footprint: impl Fn(&ReadFootprint<D>) -> proto::ReadFootprint,
    component_footprint: impl Fn(&ReadFootprint<D>) -> proto::ReadFootprint,
    section_cursor: impl Fn(&C) -> Result<proto::SectionCursor, Status>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<proto::Answer, Status> {
    use proto::answer::{Answer as Wire, Groups, Rows, SectionPage, Total, section_page};

    let rows_to_wire = |rows: &[AdapterRow], resume: Option<&rtdb_typed::filter::Keyset>, system_from: Option<&[Option<i64>]>| {
        let system_from = step::system_column(rows.len(), system_from)
            .map_err(|()| invalid("row system_from count disagrees with row count"))?;
        let extras: Vec<_> = match system_from {
            Some(times) => {
                rows.iter().zip(times.iter()).map(|((_, origin), &sf)| {
                    let mut extra = read_extra(origin, None);
                    extra.system_from = sf;
                    extra
                }).collect()
            }
            None => rows.iter().map(|(_, origin)| read_extra(origin, None)).collect(),
        };
        let wire_extras = if system_from.is_some() {
            typed_rows::ReadExtras::RowsWithSystemFrom(&extras)
        } else {
            typed_rows::ReadExtras::Rows(&extras)
        };
        Ok::<_, Status>(Rows {
            arrow_ipc: typed_rows::encode_columns(def.columns.iter(), rows.iter().map(|(row, _)| row),
                Some(wire_extras), memory)?,
            resume: resume.map(typed_wire::keyset_to_wire),
            ranked_resume: None,
            footprint: section_footprint.map(&footprint),
            ranked_meta: None,
        })
    };
    let wire = match answer {
        Answer::Rows { rows, resume } => Wire::Rows(rows_to_wire(rows, resume.as_ref(), row_system_from)?),
        Answer::SectionRows { rows, resume } => Wire::SectionPage(SectionPage {
            fragment: Some(section_page::Fragment::Rows(rows_to_wire(rows, None, None)?)),
            resume: Some(section_cursor(resume)?),
        }),
        Answer::Count(count) => Wire::Count(*count),
        Answer::EmptyRange { first_occupied } => Wire::EmptyRange(proto::answer::EmptyRange {
            first_occupied: first_occupied.map(|version| version.0),
        }),
        Answer::FirstExpiry(first) => Wire::FirstExpiry(first_expiry_to_wire(*first)),
        Answer::Groups(groups) => match super::wire_ipc::encode_groups(groups, memory)? {
            Some(arrow_ipc) => Wire::Groups(Groups {
                groups: Vec::new(),
                arrow_ipc,
            }),
            None => Wire::Groups(Groups {
                groups: groups.iter().map(typed_wire::group_to_wire).collect(),
                arrow_ipc: Bytes::new(),
            }),
        },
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
            count: Some(*count),
            sums: sums.iter().map(|sum| sum.to_be_bytes().to_vec().into()).collect(),
        }),
        Answer::Ranked(page) => Wire::Ranked(Rows {
            arrow_ipc: ranked_ipc(def, page, memory)?,
            resume: None,
            ranked_resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(footprint(&page.footprint)),
            ranked_meta: page.meta.as_ref().map(ranked_page_meta_to_wire),
        }),
        Answer::Nearest { page, served } => Wire::Nearest(proto::answer::Nearest {
            arrow_ipc: ranked_ipc(def, page, memory)?,
            resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
            footprint: Some(footprint(&page.footprint)),
            served: Some(typed_wire::vector_served_to_wire(served)),
            ranked_meta: page.meta.as_ref().map(ranked_page_meta_to_wire),
        }),
        Answer::Described(answer) => Wire::Described(typed_wire::described_to_wire(answer)),
        Answer::Fused { page, served, truncated, footprints } => {
            let columns = step::fused_columns(footprints, served, truncated, rtdb_typed::query::MAX_FUSE_COMPONENTS)
                .ok_or_else(|| invalid("a fused answer needs 2 to 32 components, each with a report slot and a truncation flag"))?;
            Wire::Fused(proto::answer::Fused {
                hits: Vec::new(),
                arrow_ipc: super::wire_ipc::encode_fused_hits(&page.rows, memory)?,
                resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
                footprint: Some(footprint(&page.footprint)),
                components: columns.footprints.iter().zip(columns.served).zip(columns.truncated)
                    .map(|((dependency, served), truncated)| proto::answer::fused::Component {
                        footprint: Some(component_footprint(dependency)),
                        served: served.as_ref().map(typed_wire::vector_served_to_wire),
                        truncated: Some(*truncated),
                        ..Default::default()
                    }).collect(),
            })
        }
        Answer::Joined { left, right, right_def, resume } => {
            // Each side's page keeps its own dependency; no join page seals a selection witness.
            let side = |def: &TableDef, page: &RankedPage<AdapterRow, D>| Ok::<_, Status>(Rows {
                arrow_ipc: ranked_ipc(def, page, memory)?,
                resume: None,
                ranked_resume: page.resume.as_ref().map(typed_wire::ranked_cursor_to_wire),
                footprint: Some(component_footprint(&page.footprint)),
                ranked_meta: None,
            });
            Wire::Joined(proto::answer::Joined {
                left: Some(side(def, left)?),
                right: right.iter().map(|page| side(right_def, page)).collect::<Result<_, _>>()?,
                resume: resume.as_ref().map(super::encode::join_cursor_to_wire),
                right_definition: Some(typed_wire::definition_to_wire(right_def, None)),
            })
        }

    };
    Ok(proto::Answer {
        answer: Some(wire),
        recorded_answer,
        answer_recipe,
        count_contributors: None,
        summary_footprint: match answer {
            Answer::Count(_)
            | Answer::EmptyRange { .. }
            | Answer::FirstExpiry(_)
            | Answer::Groups(_)
            | Answer::SectionAggregate { .. }
            | Answer::Total { .. } => section_footprint.map(&footprint),
            Answer::Rows { .. } | Answer::SectionRows { .. } | Answer::Ranked(_) | Answer::Nearest { .. }
            | Answer::Described(_) | Answer::Fused { .. } | Answer::Joined { .. } => None,
        },
    })
}

fn first_expiry_to_wire(first: FirstExpiry) -> proto::answer::FirstExpiry {
    use proto::answer::first_expiry::{Horizon, Unknown, unknown::Reason};

    let horizon = match first {
        FirstExpiry::At(at) => Horizon::AtMicros(at),
        FirstExpiry::Absent => Horizon::Absent(proto::Empty {}),
        FirstExpiry::Unknown { reason, not_before } => {
            let reason = match reason {
                ExpiryUnknown::ReaderScope => Reason::ReaderScope,
                ExpiryUnknown::Places => Reason::Places,
                ExpiryUnknown::Examined => Reason::Examined,
            };
            Horizon::Unknown(Unknown { reason: reason.into(), not_before_micros: not_before })
        }
    };
    proto::answer::FirstExpiry { horizon: Some(horizon) }
}

fn first_expiry_from_wire(wire: &proto::answer::FirstExpiry) -> Result<FirstExpiry, Status> {
    use proto::answer::first_expiry::{Horizon, unknown::Reason};

    Ok(match wire.horizon.as_ref().ok_or_else(|| invalid("a first expiry answer states no horizon"))? {
        Horizon::AtMicros(at) => FirstExpiry::At(*at),
        Horizon::Absent(_) => FirstExpiry::Absent,
        Horizon::Unknown(unknown) => FirstExpiry::Unknown {
            reason: match Reason::try_from(unknown.reason) {
                Ok(Reason::ReaderScope) => ExpiryUnknown::ReaderScope,
                Ok(Reason::Places) => ExpiryUnknown::Places,
                Ok(Reason::Examined) => ExpiryUnknown::Examined,
                Ok(Reason::Unspecified) | Err(_) => return Err(invalid("an unknown first expiry states no known reason")),
            },
            not_before: unknown.not_before_micros,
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
        system_from: None,
    }
}

fn ranked_ipc<D>(def: &TableDef, page: &RankedPage<AdapterRow, D>, memory: Option<&Arc<MemoryBudget>>) -> Result<bytes::Bytes, Status> {
    let extras: Vec<_> = page.rows.iter().map(|((_, origin), score)| read_extra(origin, Some(score.0))).collect();
    typed_rows::encode_columns(def.columns.iter(), page.rows.iter().map(|((row, _), _)| row),
        Some(typed_rows::ReadExtras::Ranked(&extras)), memory)
}

/// Decode one typed query reply under the table definition from its read page.
pub fn answer(def: &TableDef, wire: &proto::Answer) -> Result<DecodedAnswer, Status> {
    use proto::answer::Answer as Wire;

    let unwitnessed = is_unwitnessed(wire)?;
    let summary = wire.summary_footprint.as_ref();
    let mut section_footprint = summary.map(footprint_from_wire).transpose()?;
    let mut row_system_from = None;
    let answer = match wire
        .answer
        .as_ref()
        .ok_or_else(|| invalid("missing typed answer"))?
    {
        Wire::Described(described) => {
            if !step::local_evidence(summary.is_some(), !wire.recorded_answer.is_empty()) {
                return Err(invalid("Describe carries schema and coverage"));
            }
            Answer::Described(typed_wire::described(described)?)
        }
        Wire::Rows(rows) => {
            section_footprint = ordered_footprint(rows, summary)?;
            let (decoded, system_from) = ordered_rows_with_system_from(def, rows)?;
            row_system_from = system_from;
            Answer::Rows {
                rows: decoded,
                resume: rows.resume.as_ref().map(typed_wire::keyset).transpose()?,
            }
        }
        Wire::SectionPage(page) => {
            let (decoded, footprint) = section_page(def, page, summary)?;
            section_footprint = step::section_footprint(section_footprint, footprint);
            decoded
        }
        Wire::FamilySubjects(_) => return Err(invalid("a family subject page has its own reply shape")),
        Wire::Count(count) => Answer::Count(*count),
        Wire::EmptyRange(range) => Answer::EmptyRange {
            first_occupied: range.first_occupied.map(rtdb_value::coord::Version),
        },
        Wire::FirstExpiry(first) => Answer::FirstExpiry(first_expiry_from_wire(first)?),
        Wire::Groups(groups) => Answer::Groups(aggregate_groups(groups)?),
        Wire::Total(total) => Answer::Total {
            count: total.count.ok_or_else(|| invalid("a total says how many rows it counts"))?,
            sums: total
                .sums
                .iter()
                .map(|sum| integer_sum(sum))
                .collect::<Result<_, _>>()?,
        },
        Wire::Ranked(rows) => {
            if !step::local_evidence(summary.is_some(), rows.resume.is_some()) {
                return Err(invalid("a ranked answer carries only ranked read evidence"));
            }
            let meta = rows
                .ranked_meta
                .as_ref()
                .map(|meta| ranked_page_meta_from_wire(meta, true))
                .transpose()?;
            Answer::Ranked(ranked_page(
                def,
                &rows.arrow_ipc,
                rows.ranked_resume.as_ref(),
                rows.footprint.as_ref(),
                meta,
            )?)
        }
        Wire::Nearest(nearest) => nearest_answer(def, nearest, summary)?,
        Wire::Joined(joined) => joined_answer(def, joined, summary)?,
        Wire::Fused(fused) => fused_answer(fused, summary)?,

    };
    check_evidence(&answer, section_footprint.as_ref(), wire.count_contributors.is_some(), unwitnessed)?;
    let count_contributors = wire.count_contributors.as_ref().map(contributors_from_wire).transpose()?;
    Ok(DecodedAnswer {
        answer,
        section_footprint,
        recorded_answer: (!wire.recorded_answer.is_empty()).then(|| wire.recorded_answer.clone()),
        answer_recipe: wire.answer_recipe.clone(),
        count_contributors,
        row_system_from,
        unwitnessed,
    })
}

/// The rows or partial aggregate of one section, and the footprint that its rows state themselves.
type SectionAnswer = (Answer<AdapterRow, SealedSectionCursor, Bytes>, Option<Option<ReadFootprint<Bytes>>>);

fn section_page(
    def: &TableDef, page: &proto::answer::SectionPage, summary: Option<&proto::ReadFootprint>,
) -> Result<SectionAnswer, Status> {
    use proto::answer::section_page::Fragment;

    let resume = page.resume.as_ref().map(SealedSectionCursor::from_wire).transpose()?;
    let fragment = match page.fragment.as_ref().ok_or_else(|| invalid("missing section fragment"))? {
        Fragment::Rows(rows) => {
            let footprint = ordered_footprint(rows, summary)?;
            if rows.resume.is_some() {
                return Err(invalid("section rows cannot carry a row keyset"));
            }
            let rows = ordered_rows(def, rows)?;
            let resume = resume.ok_or_else(|| invalid("section rows require a continuation"))?;
            return Ok((Answer::SectionRows { rows, resume }, Some(footprint)));
        }
        Fragment::Count(count) => AggregateFragment::Count(*count),
        Fragment::Groups(groups) =>
            AggregateFragment::Groups(groups.groups.iter().map(section_group).collect::<Result<_, _>>()?),
    };
    Ok((Answer::SectionAggregate { fragment, resume }, None))
}

fn aggregate_groups(groups: &proto::answer::Groups) -> Result<Vec<Group>, Status> {
    match step::streamed(groups.arrow_ipc.len(), groups.groups.len()) {
        None => Err(invalid("groups answer cannot carry both repeated groups and arrow_ipc")),
        Some(true) => super::wire_ipc::decode_groups(&groups.arrow_ipc),
        Some(false) => groups.groups.iter()
            .map(|group| Ok(Group { key: values(&group.key)?, measures: values(&group.measures)? }))
            .collect(),
    }
}

fn nearest_answer(
    def: &TableDef, nearest: &proto::answer::Nearest, summary: Option<&proto::ReadFootprint>,
) -> Result<Answer<AdapterRow, SealedSectionCursor, Bytes>, Status> {
    if summary.is_some() {
        return Err(invalid("a nearest answer carries only ranked read evidence"));
    }
    let served = vector_served(nearest.served.as_ref())?;
    let meta = nearest.ranked_meta.as_ref().map(|meta| ranked_page_meta_from_wire(meta, false)).transpose()?;
    if meta.as_ref().is_some_and(|meta| !served.exact || meta.index_version.router_generation.is_some()) {
        return Err(invalid("a nearest answer carries ranked metadata only for exact non-router reads"));
    }
    let page = ranked_page(def, &nearest.arrow_ipc, nearest.resume.as_ref(), nearest.footprint.as_ref(), meta)?;
    if !rtdb_typed::query::answer_admission::admits_vector_served_rows(
        served.examined, served.beyond, page.rows.len() as u64,
    ) {
        return Err(invalid("nearest hits exceed the examined population inside the distance bound"));
    }
    Ok(Answer::Nearest { page, served })
}

fn join_side(def: &TableDef, rows: &proto::answer::Rows) -> Result<RankedPage<AdapterRow, Bytes>, Status> {
    if rows.resume.is_some() || rows.ranked_meta.is_some() {
        return Err(invalid("a spatial join side carries only ranked read evidence"));
    }
    ranked_page(def, &rows.arrow_ipc, rows.ranked_resume.as_ref(), rows.footprint.as_ref(), None)
}

fn joined_answer(
    def: &TableDef, joined: &proto::answer::Joined, summary: Option<&proto::ReadFootprint>,
) -> Result<Answer<AdapterRow, SealedSectionCursor, Bytes>, Status> {
    if summary.is_some() {
        return Err(invalid("a spatial join carries only its sides' read evidence"));
    }
    let right_def = typed_wire::definition(
        joined.right_definition.as_ref().ok_or_else(|| invalid("a spatial join names its right table's definition"))?,
    )?.def;
    let left = join_side(def, joined.left.as_ref().ok_or_else(|| invalid("a spatial join holds its left page"))?)?;
    let right = joined.right.iter().map(|rows| join_side(&right_def, rows)).collect::<Result<Vec<_>, _>>()?;
    if !step::join_paired(left.resume.is_some(), left.rows.len(), right.len(), rtdb_typed::query::JOIN_LEFT_ROWS as usize) {
        return Err(invalid("a spatial join pairs each left fact of its page with one right page"));
    }
    Ok(Answer::Joined {
        left, right, right_def: Box::new(right_def),
        resume: joined.resume.as_ref().map(typed_wire::join_cursor).transpose()?,
    })
}

fn fused_answer(
    fused: &proto::answer::Fused, summary: Option<&proto::ReadFootprint>,
) -> Result<Answer<AdapterRow, SealedSectionCursor, Bytes>, Status> {
    if summary.is_some() || !step::components_sound(fused.components.len(), rtdb_typed::query::MAX_FUSE_COMPONENTS) {
        return Err(invalid("a fused answer carries 2 to 32 ranked components"));
    }
    let footprints = fused.components.iter().map(|component| ranked_footprint(component.footprint.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let served = fused.components.iter().map(|component| component.served.as_ref().map(|served| vector_served(Some(served))).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let rows = fused_rows(fused, &footprints)?;
    use rtdb_typed::query::{RankedHitKey, page_admission::{Hit, fused_rows as valid_rows}};
    let tables: Vec<_> = footprints.iter().map(|component| &component.table).collect();
    if !valid_rows(&tables, &served, rows.iter().map(|(hit, score)| {
        let row = &hit.row.0;
        Hit {
            key: RankedHitKey {
                score: *score, table: Some(&hit.table), id: &row.id, place: &row.place, valid_from: row.valid.from(),
            },
            ranks: &hit.ranks,
        }
    })) {
        return Err(invalid("a fused page must identify each row and component rank uniquely"));
    }
    let resume = fused.resume.as_ref().map(typed_wire::ranked_cursor).transpose()?;
    if resume.as_ref().is_some_and(|cursor| !footprints.iter().any(|component|
        Some(&component.table) == cursor.position.table.as_ref()))
    {
        return Err(invalid("a fused continuation names a component table"));
    }
    Ok(Answer::Fused {
        page: RankedPage { rows, resume, footprint: ranked_footprint(fused.footprint.as_ref())?, meta: None },
        served, footprints,
        truncated: fused.components.iter().map(|component| component.truncated
            .ok_or_else(|| invalid("a fused component says whether it was cut short"))).collect::<Result<_, Status>>()?,
    })
}

fn fused_rows(
    fused: &proto::answer::Fused, footprints: &[ReadFootprint<Bytes>],
) -> Result<Vec<(FusedHit<AdapterRow>, F64)>, Status> {
    match step::streamed(fused.arrow_ipc.len(), fused.hits.len()) {
        None => Err(invalid("a fused answer cannot carry both repeated hits and arrow_ipc")),
        Some(true) => super::wire_ipc::decode_fused_hits(&fused.arrow_ipc, footprints),
        Some(false) => fused.hits.iter().map(|hit| fused_hit(hit, footprints)).collect(),
    }
}

fn fused_hit(
    hit: &proto::answer::fused::Hit, footprints: &[ReadFootprint<Bytes>],
) -> Result<(FusedHit<AdapterRow>, F64), Status> {
    let table = typed_wire::table(hit.table.as_ref())?;
    let row = typed_wire::typed_row(hit.row.as_ref().ok_or_else(|| invalid("a fused hit needs a row"))?)?;
    let ranks: Vec<_> = hit.ranks.iter().map(|rank| rank.rank).collect();
    if !step::ranks_sound(&ranks, footprints.len(), rtdb_typed::query::MAX_FUSE_WINDOW)
        || ranks.iter().zip(footprints).any(|(rank, component)| rank.is_some() && component.table != table)
    {
        return Err(invalid("a fused hit needs one slot per component rank"));
    }
    let score = hit.score.filter(|score| score.is_finite() && *score >= 0.0)
        .ok_or_else(|| invalid("a fused hit needs a finite score"))?;
    Ok((FusedHit { table, row: (row, fused_origin(hit)?), ranks }, F64(score)))
}

fn fused_origin(hit: &proto::answer::fused::Hit) -> Result<AdapterOrigin, Status> {
    let position = hit.origin.ok_or_else(|| invalid("a fused hit says whether it is staged"))?;
    let origin_database = if hit.origin_database.is_empty() { None } else {
        Some(hit.origin_database.as_ref().try_into().map_err(|_| invalid("a read origin database must hold sixteen bytes"))?)
    };
    if !step::origin_sound(position, origin_database.is_some()) {
        return Err(invalid("a staged read row cannot name an origin database"));
    }
    Ok(origin(&typed_rows::ReadExtra { origin: position, origin_database, score: None, system_from: None }))
}

fn check_empty_range(
    first_occupied: Option<u64>, footprint: Option<&ReadFootprint<Bytes>>, unwitnessed: bool,
) -> Result<(), Status> {
    let witnessed = footprint.is_some_and(|footprint| footprint.derived.is_some());
    if step::empty_range_sound(first_occupied, witnessed, unwitnessed) { return Ok(()); }
    Err(invalid("An empty-range answer requires its derived witness exactly when it reports absence"))
}

/// Refuses an answer whose footprint or contributors belong to an answer of another kind.
fn check_evidence(
    answer: &Answer<AdapterRow, SealedSectionCursor, Bytes>, footprint: Option<&ReadFootprint<Bytes>>, contributors: bool,
    unwitnessed: bool,
) -> Result<(), Status> {
    if let Answer::EmptyRange { first_occupied } = answer {
        check_empty_range(first_occupied.map(|version| version.0), footprint, unwitnessed)?;
    }
    let (counted, aggregated) = footprint.map_or((false, false), |footprint|
        (footprint.count_contributor_digest.is_some(), footprint.aggregate_contributor_digest.is_some()));
    if !step::part_belongs(counted, matches!(answer, Answer::Count(_))) {
        return Err(invalid("a contributor digest belongs to a complete count"));
    }
    if !step::part_belongs(aggregated, matches!(answer, Answer::Groups(_) | Answer::Total { .. })) {
        return Err(invalid("an aggregate contributor digest belongs to complete Groups or Total"));
    }
    check_contributors(answer, contributors)
}

fn check_contributors(
    answer: &Answer<AdapterRow, SealedSectionCursor, Bytes>, contributors: bool,
) -> Result<(), Status> {
    let count = matches!(answer, Answer::Count(_) | Answer::SectionAggregate { fragment: AggregateFragment::Count(_), .. });
    if step::part_belongs(contributors, count) { return Ok(()); }
    Err(invalid("contributor evidence belongs to a Count"))
}

/// Whether the answer is of a read that asked for no witness. Such an answer says so in each footprint and carries nothing
/// that could be presented.
fn is_unwitnessed(wire: &proto::Answer) -> Result<bool, Status> {
    use proto::read_footprint::Dependency;

    let mut unasked = 0;
    let mut stated = 0;
    for footprint in wire.stated_footprints() {
        stated += 1;
        if matches!(footprint.dependency, Some(Dependency::Unwitnessed(_))) { unasked += 1; }
    }
    step::unwitnessed(unasked, stated, proto::carries_record(wire))
        .ok_or_else(|| invalid("an unwitnessed answer carries nothing to present, and each of its footprints says so"))
}

fn contributors_to_wire(page: &Page) -> Result<proto::CountContributorPage, Status> {
    let frames = count_contributors::frames(page).map_err(|_| invalid("a count contributor page differs from its charge"))?;
    Ok(proto::CountContributorPage {
        frames: frames.into_iter().map(Bytes::from).collect(),
        next: page.next.as_ref().map(contributor_position_to_wire),
    })
}

fn contributors_from_wire(page: &proto::CountContributorPage) -> Result<Page, Status> {
    count_contributors::open(&page.frames, page.next.as_ref().map(contributor_position_from_wire).transpose()?)
        .map_err(|_| invalid("a count contributor page exceeds its bound or holds a malformed frame"))
}

pub(crate) fn contributor_position_to_wire(position: &count_contributors::Position) -> proto::query::ContributorPosition {
    let (key, valid_from_micros, delivered) = step::contributor_fields(&position.key, position.valid_from, position.delivered);
    proto::query::ContributorPosition { key: Bytes::copy_from_slice(key), valid_from_micros, delivered }
}

pub(crate) fn contributor_position_from_wire(position: &proto::query::ContributorPosition) -> Result<count_contributors::Position, Status> {
    let (key, valid_from, delivered) = step::contributor_cursor(&position.key, position.valid_from_micros, position.delivered)
        .ok_or_else(|| invalid("a contributor position must name each of its parts"))?;
    Ok(count_contributors::Position { key: key.to_vec(), valid_from, delivered })
}

fn ordered_footprint(
    rows: &proto::answer::Rows,
    summary: Option<&proto::ReadFootprint>,
) -> Result<Option<ReadFootprint<Bytes>>, Status> {
    if !step::ordered_only(summary.is_some(), rows.ranked_resume.is_some(), rows.ranked_meta.is_some()) {
        return Err(invalid(
            "an ordered answer carries only its ordered read evidence",
        ));
    }
    rows.footprint.as_ref().map(footprint_from_wire).transpose()
}

fn ordered_rows(def: &TableDef, rows: &proto::answer::Rows) -> Result<Vec<AdapterRow>, Status> {
    ordered_rows_with_system_from(def, rows).map(|(rows, _)| rows)
}

fn ordered_rows_with_system_from(
    def: &TableDef, rows: &proto::answer::Rows,
) -> Result<(Vec<AdapterRow>, Option<Vec<Option<i64>>>), Status> {
    let (decoded, has_system_from) =
        typed_rows::decode_read_with_system_from(def, &rows.arrow_ipc, typed_rows::ReadLayout::Rows)?;
    if has_system_from {
        let mut system_from = Vec::with_capacity(decoded.len());
        let mut out = Vec::with_capacity(decoded.len());
        for (row, extra) in decoded {
            system_from.push(extra.system_from);
            out.push((row, origin(&extra)));
        }
        Ok((out, Some(system_from)))
    } else {
        Ok((decoded.into_iter().map(|(row, extra)| (row, origin(&extra))).collect(), None))
    }
}

const MAX_TEXT_SERVED_TERMS: usize = 256;

fn ranked_page_meta_to_wire(meta: &RankedPageMeta) -> proto::RankedPageMeta {
    proto::RankedPageMeta {
        index_version: Some(proto::RankedIndexVersion {
            table_generation: Some(meta.index_version.table_generation),
            projection_identity: Bytes::copy_from_slice(&meta.index_version.projection_identity),
            router_generation: meta.index_version.router_generation,
        }),
        text_served: meta.text_served.as_ref().map(|served| proto::TextServed {
            documents: Bytes::copy_from_slice(&served.statistics.documents.to_be_bytes()),
            length: Bytes::copy_from_slice(&served.statistics.length.to_be_bytes()),
            frequencies: served
                .statistics
                .frequencies
                .iter()
                .map(|frequency| Bytes::copy_from_slice(&frequency.to_be_bytes()))
                .collect(),
            mode: match served.mode {
                TextCorpusMode::Exact => proto::text_served::CorpusMode::Exact as i32,
                TextCorpusMode::PublishedEpoch => proto::text_served::CorpusMode::PublishedEpoch as i32,
            },
        }),
    }
}

/// Admit the index generation and corpus statistics, allowing corpus information only for text.
pub fn ranked_page_meta_from_wire(
    wire: &proto::RankedPageMeta,
    allow_text_served: bool,
) -> Result<RankedPageMeta, Status> {
    let version = wire
        .index_version
        .as_ref()
        .ok_or_else(|| invalid("ranked metadata requires an index version"))?;
    let projection_identity: [u8; 32] = version
        .projection_identity
        .as_ref()
        .try_into()
        .map_err(|_| invalid("ranked index projection identity must hold thirty-two bytes"))?;
    let index_version = RankedIndexVersion {
        table_generation: present("ranked_index_version.table_generation", version.table_generation).map_err(field_refused)?,
        projection_identity,
        router_generation: version.router_generation,
    };
    if !step::part_belongs(wire.text_served.is_some(), allow_text_served) {
        return Err(invalid("text corpus metadata belongs only to a text ranked answer"));
    }
    let text_served = wire.text_served.as_ref().map(text_served_from_wire).transpose()?;
    Ok(RankedPageMeta { index_version, text_served })
}

fn text_served_from_wire(served: &proto::TextServed) -> Result<TextServed, Status> {
    if !step::terms_fit(served.frequencies.len(), MAX_TEXT_SERVED_TERMS) {
        return Err(invalid("text corpus metadata exceeds bounded query term count"));
    }
    let mode = corpus_mode(served.mode)?;
    let documents = integer_sum(&served.documents)?;
    let length = integer_sum(&served.length)?;
    if !step::corpus_sound(documents, length) {
        return Err(invalid("text corpus statistics cannot be negative"));
    }
    let mut frequencies = Vec::with_capacity(served.frequencies.len());
    for raw in &served.frequencies {
        let frequency = integer_sum(raw)?;
        if !step::frequency_sound(frequency, documents) {
            return Err(invalid("text term document frequency is out of range"));
        }
        frequencies.push(frequency);
    }
    Ok(TextServed { statistics: TextStatistics { documents, length, frequencies }, mode })
}

fn corpus_mode(mode: i32) -> Result<TextCorpusMode, Status> {
    use proto::text_served::CorpusMode;

    match CorpusMode::try_from(mode).map_err(|_| invalid("unknown text corpus mode"))? {
        CorpusMode::Unspecified => Err(invalid("unspecified text corpus mode")),
        CorpusMode::Exact => Ok(TextCorpusMode::Exact),
        CorpusMode::PublishedEpoch => Ok(TextCorpusMode::PublishedEpoch),
    }
}

fn ranked_page(
    def: &TableDef,
    bytes: &[u8],
    resume: Option<&proto::RankedCursor>,
    footprint: Option<&proto::ReadFootprint>,
    meta: Option<RankedPageMeta>,
) -> Result<RankedPage<AdapterRow, Bytes>, Status> {
    let rows = typed_rows::decode_read(def, bytes, typed_rows::ReadLayout::Ranked)?;
    Ok(RankedPage {
        rows: rows
            .into_iter()
            .map(|(row, extra)| Ok(((row, origin(&extra)), rank_score(&extra)?)))
            .collect::<Result<_, Status>>()?,
        resume: resume.map(typed_wire::ranked_cursor).transpose()?,
        footprint: ranked_footprint(footprint)?,
        meta,
    })
}

/// Admit the required dependency of a ranked page or fusion component.
pub fn ranked_footprint(
    footprint: Option<&proto::ReadFootprint>,
) -> Result<ReadFootprint<Bytes>, Status> {
    let footprint = footprint_from_wire(footprint.ok_or_else(|| invalid("a ranked answer requires a footprint"))?)?;
    if footprint.aggregate_contributor_digest.is_some() {
        return Err(invalid("a ranked footprint cannot carry an aggregate contributor digest"));
    }
    Ok(footprint)
}

/// Admit the scope, authenticated contributors and statistics disclosures of a read.
pub fn footprint_from_wire(footprint: &proto::ReadFootprint) -> Result<ReadFootprint<Bytes>, Status> {
    use proto::read_footprint::Dependency;
    let derived = match footprint.dependency.as_ref() {
        Some(Dependency::PlaceWide(_) | Dependency::Unwitnessed(_)) => None,
        Some(Dependency::Derived(sealed)) if !sealed.is_empty() => Some(sealed.clone()),
        _ => return Err(invalid("a read footprint requires a dependency")),
    };
    let told = carried::footprint(footprint);
    let count_contributor_digest = told.count_digest.as_deref().map(|digest| {
        if derived.is_none() {
            return Err(invalid("a count contributor digest requires an authenticated dependency"));
        }
        digest.try_into().map_err(|_| invalid("a count contributor digest must have 32 bytes"))
    }).transpose()?;
    let aggregate_contributor_digest = told.aggregate_digest.as_deref().map(|digest| {
        if derived.is_none() {
            return Err(invalid("an aggregate contributor digest requires an authenticated dependency"));
        }
        digest.try_into().map_err(|_| invalid("an aggregate contributor digest must have 32 bytes"))
    }).transpose()?;
    Ok(ReadFootprint {
        table: typed_wire::table(footprint.table.as_ref())?,
        places: told.rows.places.iter().map(|place| place.to_vec()).collect(),
        families: told.rows.families.iter().map(|family| family.to_vec()).collect(),
        derived,
        text_statistics_partition_limit: told.statistics_limited.ok_or_else(|| invalid("a footprint says whether its statistics were limited"))?,
        text_scores_may_be_sampled: told.may_be_sampled.ok_or_else(|| invalid("a footprint says whether its scores may be sampled"))?,
        count_contributor_digest,
        aggregate_contributor_digest,
    })
}

/// Admit the route, recall, distance bound and continuation claims of a vector page.
pub fn vector_served(served: Option<&proto::VectorServed>) -> Result<VectorServed, Status> {
    let served = served.ok_or_else(|| invalid("a vector answer requires the served mode"))?;
    let mode = vector_mode(served)?;
    let route = vector_route(served)?;
    let after_approximate = present("vector_served.after_approximate", served.after_approximate).map_err(field_refused)?;
    let report = VectorServed {
        route,
        mode,
        exact: served.exact,
        bound: F64(served.bound),
        examined: served.examined,
        beyond: served.beyond,
        after_approximate,
    };
    if report.observed_page() { Ok(report) } else { Err(invalid("inconsistent vector execution report")) }
}

fn vector_mode(served: &proto::VectorServed) -> Result<Nearness, Status> {
    use proto::vector_served::Mode;

    match Mode::try_from(served.mode) {
        Ok(Mode::Exact) if served.recall_target == 1.0 => Ok(Nearness::Exact),
        Ok(Mode::Approximate) if served.recall_target > 0.0 && served.recall_target <= 1.0 =>
            Ok(Nearness::Approximate { recall: F64(served.recall_target) }),
        _ => Err(invalid("a vector answer requires a recognized served mode and recall target")),
    }
}

fn vector_route(served: &proto::VectorServed) -> Result<VectorRoute, Status> {
    use proto::vector_served::Route;
    use rtdb_typed::read::ExactFallback;

    match Route::try_from(served.route) {
        Ok(Route::Flat) => Ok(VectorRoute::Flat),
        Ok(Route::ReaderScope) => Ok(VectorRoute::Fallback(ExactFallback::ReaderScope)),
        Ok(Route::NoActiveRouter) => Ok(VectorRoute::Fallback(ExactFallback::NoActiveRouter)),
        Ok(Route::Router) => Ok(VectorRoute::Router),
        Ok(Route::Unknown) => Ok(VectorRoute::Unknown),
        _ => Err(invalid("unrecognized vector execution route")),
    }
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
    fn contributor_positions_preserve_zero_and_reject_either_missing_coordinate() {
        for (valid_from, delivered) in [(0, 0), (i64::MIN, u64::MAX), (i64::MAX, 1)] {
            let cursor = count_contributors::Position { key: vec![0, 255, 0], valid_from, delivered };
            let mut wire = contributor_position_to_wire(&cursor);
            assert_eq!(contributor_position_from_wire(&wire).unwrap(), cursor);
            wire.valid_from_micros = None;
            assert!(contributor_position_from_wire(&wire).is_err());
            wire.valid_from_micros = Some(valid_from);
            wire.delivered = None;
            assert!(contributor_position_from_wire(&wire).is_err());
        }
    }

    #[test]
    fn an_empty_nearest_answer_preserves_its_score_schema_and_served_metadata() {
        use rtdb_arrow_ipc::reader::StreamReader;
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
                valid_mode: false.into(),
                expires: false,
                place_by: None,
                domain: None,
            }.into(),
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
                        text_scores_may_be_sampled: false,
                        count_contributor_digest: None,
                        aggregate_contributor_digest: None,
                    },
                    meta: None,
                },
                served: VectorServed {
                    route: rtdb_typed::query::VectorRoute::Flat,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 0,
                    beyond: 0,
                    after_approximate: false,
                },
            },
            section_footprint: None,
            series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
        };
        let Some(proto::answer::Answer::Nearest(wire)) =
            sealed_answer_to_wire(&answer, FootprintWitness::PlaceWide, None, &MemoryBudget::new(1 << 20)).unwrap().answer
        else {
            panic!("expected nearest answer");
        };
        let mut served = wire.served.unwrap();
        use proto::vector_served::Route;
        assert_eq!(served.route, Route::Flat as i32);
        for route in [0, -1, Route::Unknown as i32, Route::Router as i32, Route::ReaderScope as i32] {
            served.route = route;
            assert!(vector_served(Some(&served)).is_err());
        }
        served.route = Route::Flat as i32;
        assert!(crate::typed::vector_served(Some(&proto::VectorServed { after_approximate: None, ..served.clone() })).is_err());
        assert!(vector_served(Some(&proto::VectorServed { after_approximate: Some(true), ..served.clone() })).is_err());
        assert_eq!(vector_served(Some(&served)).unwrap().route, rtdb_typed::query::VectorRoute::Flat);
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
    fn columnar_answer_to_wire_streams_identical_ipc_to_row_path() {
        use arrow_array::{
            ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray,
            TimestampMicrosecondArray, UInt64Array,
            builder::{BinaryBuilder, ListBuilder},
        };
        use arrow_schema::{DataType, Field};
        use rtdb_typed::{
            filter::Keyset,
            model::{ColumnDef, ColumnType, Row, ValidTime, Value},
            query::Answer,
            read::{AdapterOrigin, ColumnarRows, arrow_read_schema},
        };
        use std::{collections::BTreeSet, sync::Arc};

        let def = TableDef {
            table: TableName::new("app", "items").unwrap(),
            columns: vec![
                ColumnDef { name: "qty".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "name".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ],
            indexes: Vec::new(),
            valid_mode: true.into(),
            expires: true,
            place_by: None,
            domain: None,
        };
        let row = Row {
            id: b"item-1".to_vec(),
            place: b"us".to_vec(),
            units: BTreeSet::from([b"u1".to_vec()]),
            valid: ValidTime { from: 100, to: Some(200) },
            expires: Some(500),
            columns: BTreeMap::from([
                ("qty".into(), Value::Int64(42)),
                ("name".into(), Value::Utf8("widget".into())),
            ]),
        };
        let origin = AdapterOrigin::Committed { database: Some([3u8; 16]), position: 19 };
        let resume = Some(Keyset(vec![Value::Binary(row.key()), Value::Timestamp(100)]));

        let schema = arrow_read_schema(&def);
        let mut units = ListBuilder::new(BinaryBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
        units.values().append_value(b"u1");
        units.append(true);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(BinaryArray::from(vec![b"item-1".as_slice()])),
            Arc::new(BinaryArray::from(vec![b"us".as_slice()])),
            Arc::new(units.finish()),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(100)]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(200)]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(500)]).with_timezone("UTC")),
            Arc::new(Int64Array::from(vec![Some(42)])),
            Arc::new(StringArray::from(vec![Some("widget")])),
            Arc::new(UInt64Array::from(vec![19])),
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size([Some([3u8; 16])].into_iter(), 16).unwrap()),
        ];
        let batch = RecordBatch::try_new(schema, columns).unwrap();

        let row_answer = TypedAnswer {
            def: def.clone().into(),
            visibility_column: None,
            uncovered_fields: BTreeSet::new(),
            answer: Answer::Rows { rows: vec![(row.clone(), origin)], resume: resume.clone() },
            section_footprint: None,
            series_digest: None, row_erasure: None,
            count_contributors: None,
            row_system_from: None,
        };
        let empty_holder = TypedAnswer {
            answer: Answer::Rows { rows: Vec::new(), resume: resume.clone() },
            ..row_answer.clone()
        };
        let columnar = ColumnarRows { batch: batch.clone(), resume: resume.clone() };

        let memory = MemoryBudget::new(1 << 20);
        let wire_row = sealed_answer_to_wire(&row_answer, FootprintWitness::PlaceWide, None, &memory).unwrap();
        let wire_col = columnar_answer_to_wire(&empty_holder, &columnar, FootprintWitness::PlaceWide, None, &memory).unwrap();
        assert_eq!(wire_col, wire_row, "columnar IPC bytes must match row path byte-for-byte");

        let decoded_row = answer(&def, &wire_row).unwrap();
        let decoded_col = answer(&def, &wire_col).unwrap();
        assert_eq!(decoded_col, decoded_row);
        let mut other = def.clone();
        other.valid_mode = rtdb_typed::model::ValidMode::None;
        assert!(answer(&other, &wire_col).is_err());
        other = def.clone();
        other.expires = false;
        assert!(answer(&other, &wire_row).is_err());
        other = def.clone();
        other.columns.swap(0, 1);
        assert!(answer(&other, &wire_col).is_err());

        let vacant = ColumnarRows { batch: RecordBatch::new_empty(arrow_read_schema(&def)), resume: None };
        let empty = columnar_answer_to_wire(&empty_holder, &vacant, FootprintWitness::PlaceWide, None, &memory).unwrap();
        assert!(answer(&def, &empty).is_ok());
        assert!(answer(&other, &empty).is_err());

        let sf_schema = rtdb_typed::read::arrow_read_schema_with_system_from(&def);
        let mut sf_columns = batch.columns().to_vec();
        sf_columns.push(Arc::new(TimestampMicrosecondArray::from(vec![Some(123_456)]).with_timezone("UTC")));
        let sf_batch = RecordBatch::try_new(Arc::clone(&sf_schema), sf_columns).unwrap();
        let sf_row_answer = TypedAnswer {
            row_system_from: Some(vec![Some(123_456)]),
            ..row_answer.clone()
        };
        let sf_wire_row = sealed_answer_to_wire(&sf_row_answer, FootprintWitness::PlaceWide, None, &memory).unwrap();
        let sf_wire_col = columnar_answer_to_wire(
            &empty_holder,
            &ColumnarRows { batch: sf_batch, resume: resume.clone() },
            FootprintWitness::PlaceWide,
            None,
            &memory,
        ).unwrap();
        assert_eq!(sf_wire_col, sf_wire_row, "columnar _system_from IPC must match row path byte-for-byte");
        let sf_decoded = answer(&def, &sf_wire_col).unwrap();
        assert_eq!(sf_decoded.row_system_from, Some(vec![Some(123_456)]));
        assert_eq!(answer_to_wire(&def, &sf_decoded).unwrap(), sf_wire_col);
        for times in [vec![], vec![None, Some(0)]] {
            let mismatch = DecodedAnswer { row_system_from: Some(times), ..sf_decoded.clone() };
            assert_eq!(answer_to_wire(&def, &mismatch).unwrap_err().message(), "row system_from count disagrees with row count");
        }

        let sf_vacant = ColumnarRows { batch: RecordBatch::new_empty(sf_schema), resume: None };
        let sf_empty = columnar_answer_to_wire(&empty_holder, &sf_vacant, FootprintWitness::PlaceWide, None, &memory).unwrap();
        assert_eq!(answer(&def, &sf_empty).unwrap().row_system_from, Some(Vec::new()));
    }

    #[test]
    fn ranked_page_meta_round_trips_and_enforces_strict_bounds_on_rows_and_nearest() {
        use std::collections::BTreeSet;
        use rtdb_typed::model::{ColumnDef, ColumnType, TableName};

        let def = TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: vec![ColumnDef {
                name: "body".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let footprint = ReadFootprint {
            table: def.table.clone(),
            places: BTreeSet::from([b"p".to_vec()]),
            families: BTreeSet::new(),
            derived: Some(Bytes::from_static(b"witness")),
            text_statistics_partition_limit: false,
            text_scores_may_be_sampled: false,
            count_contributor_digest: None,
            aggregate_contributor_digest: None,
        };
        let text_meta = RankedPageMeta {
            index_version: RankedIndexVersion {
                table_generation: 7,
                projection_identity: [0xAB; 32],
                router_generation: None,
            },
            text_served: Some(TextServed {
                statistics: TextStatistics {
                    documents: 12,
                    length: 180,
                    frequencies: vec![3, 12],
                },
                mode: TextCorpusMode::Exact,
            }),
        };
        let text_answer = DecodedAnswer {
            answer: Answer::Ranked(RankedPage {
                rows: Vec::new(),
                resume: None,
                footprint: footprint.clone(),
                meta: Some(text_meta.clone()),
            }),
            section_footprint: None,
            recorded_answer: None,
            answer_recipe: Bytes::new(),
            count_contributors: None,
            row_system_from: None, unwitnessed: false,
        };
        let wire_text = answer_to_wire(&def, &text_answer).unwrap();
        let decoded_text = answer(&def, &wire_text).unwrap();
        assert_eq!(decoded_text, text_answer);
        let mut mixed = wire_text.clone();
        let Some(proto::answer::Answer::Ranked(rows)) = &mut mixed.answer else { panic!("missing ranked rows") };
        rows.resume = Some(Default::default());
        assert_eq!(answer(&def, &mixed).unwrap_err().message(), "a ranked answer carries only ranked read evidence");
        let described = proto::Answer {
            answer: Some(proto::answer::Answer::Described(Default::default())),
            recorded_answer: Bytes::from_static(b"recorded"),
            ..Default::default()
        };
        assert_eq!(answer(&def, &described).unwrap_err().message(), "Describe carries schema and coverage");

        let vec_meta = RankedPageMeta {
            index_version: RankedIndexVersion {
                table_generation: 9,
                projection_identity: [0xCD; 32],
                router_generation: None,
            },
            text_served: None,
        };
        let nearest_answer = DecodedAnswer {
            answer: Answer::Nearest {
                page: RankedPage {
                    rows: Vec::new(),
                    resume: None,
                    footprint: footprint.clone(),
                    meta: Some(vec_meta.clone()),
                },
                served: VectorServed {
                    route: rtdb_typed::query::VectorRoute::Flat,
                    mode: Nearness::Exact,
                    exact: true,
                    examined: 5,
                    beyond: 0,
                    after_approximate: false,
                    bound: F64(0.5),
                },
            },
            section_footprint: None,
            recorded_answer: None,
            answer_recipe: Bytes::new(),
            count_contributors: None,
            row_system_from: None, unwitnessed: false,
        };
        let wire_nearest = answer_to_wire(&def, &nearest_answer).unwrap();
        let decoded_nearest = answer(&def, &wire_nearest).unwrap();
        assert_eq!(decoded_nearest, nearest_answer);

        // Reject text_served on Answer::Nearest.
        let mut bad_nearest = wire_nearest.clone();
        if let Some(proto::answer::Answer::Nearest(nearest)) = &mut bad_nearest.answer {
            nearest.ranked_meta = Some(ranked_page_meta_to_wire(&text_meta));
        }
        assert!(answer(&def, &bad_nearest).is_err());

        // Reject router_generation on exact Answer::Nearest.
        let mut router_on_exact = wire_nearest.clone();
        if let Some(proto::answer::Answer::Nearest(nearest)) = &mut router_on_exact.answer {
            nearest.ranked_meta.as_mut().unwrap().index_version.as_mut().unwrap().router_generation = Some(1);
        }
        assert!(answer(&def, &router_on_exact).is_err());

        // Reject ranked_meta on approximate Answer::Nearest.
        let mut approx_with_meta = wire_nearest;
        if let Some(proto::answer::Answer::Nearest(nearest)) = &mut approx_with_meta.answer {
            nearest.served.as_mut().unwrap().exact = false;
        }
        assert!(answer(&def, &approx_with_meta).is_err());

        // Reject bad projection_identity length, unspecified mode, frequency > documents, >256 terms.
        let mut bad_id = ranked_page_meta_to_wire(&text_meta);
        bad_id.index_version.as_mut().unwrap().projection_identity = Bytes::from_static(&[1; 31]);
        assert!(ranked_page_meta_from_wire(&bad_id, true).is_err());

        let mut bad_mode = ranked_page_meta_to_wire(&text_meta);
        bad_mode.text_served.as_mut().unwrap().mode = 0;
        assert!(ranked_page_meta_from_wire(&bad_mode, true).is_err());

        let mut bad_freq = ranked_page_meta_to_wire(&text_meta);
        bad_freq.text_served.as_mut().unwrap().frequencies[0] = Bytes::copy_from_slice(&13i128.to_be_bytes());
        assert!(ranked_page_meta_from_wire(&bad_freq, true).is_err());

        let mut too_many_terms = ranked_page_meta_to_wire(&text_meta);
        too_many_terms.text_served.as_mut().unwrap().frequencies =
            vec![Bytes::copy_from_slice(&1i128.to_be_bytes()); MAX_TEXT_SERVED_TERMS + 1];
        assert!(ranked_page_meta_from_wire(&too_many_terms, true).is_err());

        // Reject ranked_meta attached to non-ranked Answer::Rows.
        let non_ranked_rows = proto::Answer {
            answer: Some(proto::answer::Answer::Rows(proto::answer::Rows {
                arrow_ipc: Bytes::new(),
                resume: None,
                ranked_resume: None,
                footprint: None,
                ranked_meta: Some(ranked_page_meta_to_wire(&vec_meta)),
            })),
            ..Default::default()
        };
        let err = answer(&def, &non_ranked_rows).unwrap_err();
        assert!(err.message().contains("an ordered answer carries only its ordered read evidence"));
    }
}
