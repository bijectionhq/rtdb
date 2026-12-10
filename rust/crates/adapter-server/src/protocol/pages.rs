//! The typed change feed's projection of a database's touches, shared by the live feed and the sealed feed; the typed
//! read's page, shared by the live read and the sealed read; and the refusals and seals the adapter routes share.
//!
//! A page reads the touches after the cursor of each table an interest reads, under the table's definition: only the
//! key ranges of the interests' places, unless an interest on the table follows every place or a place family, once for
//! each label scope its interests read under. It finds the interests that read each touched row through the feed's
//! interest index, keeps those whose own scope the touch was read under, matches their filters, and pages the events by
//! batch, or returns the marker of the restore the cursor sits in.

use std::collections::BTreeMap;

use {
    rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterRows},
    rtdb_typed::read::{AdapterOrigin, AdapterRow, AdapterWork, TypedAnswer},
};
use rtdb_value::id::TableRef;
use tonic::Status;
use rtdb_typed::model::{Defined, Row, TableName};
use rtdb_typed::query::RankedPage;

use crate::protocol::{
    DatabaseId, Outcome, RowChangeResponse, interests::{InterestId, InterestIndex, TableRead}, proto::{self, refusal::Reason},
    typed_rows, typed_wire,
};

/// The groups one change page selects when the request names no smaller limit.
const MAX_CHANGE_GROUPS: usize = 1024;

/// The head a typed change page reads: an attached database's, or a terminally sealed history's.
#[async_trait::async_trait]
pub trait TypedChangeSource: Send + Sync {
    /// The definition of a typed table at the head; an undefined table is refused `UnknownTable`.
    async fn definition(&self, table: &TableName) -> Outcome<Defined>;

    /// The touches of one table the request selects.
    async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges>;
}

/// One typed change page's selection: the feed's interests, each under its own admission, the exclusive cursor, the
/// optional inclusive upper cut and the group limit (zero selects the server default).
pub struct TypedChangesRead<'a, A> {
    pub interests: &'a InterestIndex<A>,
    pub after: u64,
    pub through: Option<u64>,
    pub limit_groups: u32,
}

/// One selected event before its group is encoded.
struct Selected {
    interest: InterestId,
    table: TableName,
    place: Vec<u8>,
    id: Vec<u8>,
    event: SelectedEvent,
}

enum SelectedEvent {
    Put(Row),
    Touched,
    Delete,
    Erased,
}

/// The typed change page `read` selects from `source`, each interest's events read as its own label scope reads them,
/// or as an unscoped principal does. A page reaching past the head is refused `Unindexed`; an index with no interest
/// reads no table and is refused `InvalidRequest`.
pub async fn project_typed_changes<A>(
    source: &dyn TypedChangeSource,
    database: DatabaseId,
    read: TypedChangesRead<'_, A>,
) -> Outcome<RowChangeResponse> {
    if read.interests.is_empty() {
        return Err(Reason::InvalidRequest(proto::Empty {}));
    }
    let mut tables = BTreeMap::new();
    for table in read.interests.tables() {
        let def = source.definition(table).await?;
        tables.insert(table.clone(), def);
    }
    let mut seen = u64::MAX;
    let mut through = u64::MAX;
    let mut touched = Vec::with_capacity(tables.len());
    let mut touch_memory = Vec::new();
    let mut times = BTreeMap::new();
    for name in tables.keys() {
        let ranges = match read.interests.table_read(name) {
            TableRead::Whole => Vec::new(),
            TableRead::Places(ranges) => ranges,
        };
        // Each scope reads the table once: a touch it withholds or hides reaches none of that scope's interests.
        for scope in read.interests.scopes(name) {
            let changes = source.touches(AdapterChangesRequest {
                table: name.table_ref(), ranges: ranges.clone(), after: read.after, through: read.through, scope: scope.clone(),
            }).await?;
            match changes {
                AdapterChanges::Restored { cap, at, cap_time } => {
                    return Ok(RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) });
                }
                AdapterChanges::Expired { floor, floor_time, last_restore } => {
                    let floor = proto::Cut { database_id: database.to_wire(), position: floor, time_micros: floor_time.map(|time| time.0) };
                    return Err(cursor_expired(floor, last_restore));
                }
                AdapterChanges::Touches { seen: table_seen, through: table_through, touches, times: table_times, memory } => {
                    seen = seen.min(table_seen);
                    through = through.min(table_through);
                    times.extend(table_times);
                    touched.push((name, scope, touches));
                    touch_memory.push(memory);
                }
            }
        }
    }
    if read.through.is_some_and(|requested| requested > seen) {
        return Err(Reason::Unindexed(proto::Empty {}));
    }
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut groups = BTreeMap::<u64, Vec<Selected>>::new();
    for (name, scope, touches) in touched {
        let def = &tables[name];
        for touch in touches {
            if touch.at <= read.after || touch.at > through || !touch.visible || touch.withheld { continue; }
            // A typed row's storage key names its place and id.
            let (place, id) = rtdb_value::place::split_key(&touch.key).ok_or_else(incomplete)?;
            let row = match &touch.change {
                AdapterChange::Put { cells, valid } => {
                    let row = rtdb_tx::typed::cells::row(def, &touch.key, *valid, cells).map_err(|_| incomplete())?;
                    let live = times.get(&touch.at).is_none_or(|time| row.live_at(time.0));
                    if !live { continue; }
                    Some(row)
                }
                AdapterChange::Delete | AdapterChange::Erase { .. } => None,
            };
            for (interest, selection, read_as) in read.interests.reading(name, place) {
                if read_as != scope { continue; }
                let event = match (&touch.change, &row) {
                    (AdapterChange::Put { .. }, Some(row)) => {
                        if !selection.matches(row) { continue; }
                        if selection.ids_only { SelectedEvent::Touched } else { SelectedEvent::Put(row.clone()) }
                    }
                    (AdapterChange::Put { .. }, None) => continue,
                    (AdapterChange::Delete, _) => SelectedEvent::Delete,
                    (AdapterChange::Erase { .. }, _) => SelectedEvent::Erased,
                };
                groups.entry(touch.at).or_default().push(Selected {
                    interest,
                    table: name.clone(),
                    place: place.to_vec(),
                    id: id.to_vec(),
                    event,
                });
            }
        }
    }
    let limit = std::num::NonZeroUsize::new(read.limit_groups as usize).map_or(MAX_CHANGE_GROUPS, |limit| limit.get().min(MAX_CHANGE_GROUPS));
    if groups.len() > limit {
        let last = *groups.keys().nth(limit - 1).expect("a group within the limit");
        groups.retain(|at, _| *at <= last);
        through = last;
    }
    let time = times.get(&through).ok_or_else(incomplete)?;
    let groups = groups.into_iter().map(|(at, selected)| encode_group(at, selected, &tables)).collect::<Outcome<Vec<_>>>()?;
    let page = proto::RowChangePage {
        after: read.after,
        through: Some(proto::Cut { database_id: database.to_wire(), position: through, time_micros: (through > 0).then_some(time.0) }),
        groups,
        sealed: None,
    };
    Ok(RowChangeResponse::Page(page))
}

/// One batch's selected events, with its put rows as one Arrow stream per table in event order.
fn encode_group(at: u64, selected: Vec<Selected>, tables: &BTreeMap<TableName, Defined>) -> Outcome<proto::RowChangeGroup> {
    use proto::row_event::Event;

    let mut rows = BTreeMap::<TableName, Vec<Row>>::new();
    let mut order = Vec::new();
    let mut events = Vec::with_capacity(selected.len());
    for Selected { interest, table, place, id, event } in selected {
        let event = match event {
            SelectedEvent::Put(row) => {
                let table_rows = rows.entry(table.clone()).or_insert_with(|| { order.push(table.clone()); Vec::new() });
                table_rows.push(row);
                Event::Put(u32::try_from(table_rows.len() - 1).unwrap_or(u32::MAX))
            }
            SelectedEvent::Touched => Event::Touched(proto::Empty {}),
            SelectedEvent::Delete => Event::Delete(proto::Empty {}),
            SelectedEvent::Erased => Event::Erased(proto::Empty {}),
        };
        events.push(proto::RowEvent {
            interest,
            table: Some(typed_wire::table_to_wire(&table)),
            place: place.into(),
            id: id.into(),
            event: Some(event),
        });
    }
    let rows = order.into_iter().map(|table| {
        let arrow_ipc = typed_rows::encode(&tables[&table].def, &rows[&table], None).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        Ok(proto::TableRows { table: Some(typed_wire::table_to_wire(&table)), arrow_ipc })
    }).collect::<Outcome<Vec<_>>>()?;
    Ok(proto::RowChangeGroup { at, events, rows })
}

/// The refusal of a cursor below the floor, with the newest restore it missed, or the confirmation that it missed none.
pub fn cursor_expired(floor: proto::Cut, last_restore: Option<rtdb_database::feeds::ExpiredRestore>) -> Reason {
    use proto::refusal::cursor_expired::Restores;
    let restores = match last_restore {
        Some(restore) => Restores::LastRestore(proto::ChangesRestored {
            cap: Some(restore.cap),
            at: Some(restore.at),
            cap_time_micros: restore.cap_time.map(|time| time.0),
        }),
        None => Restores::NoRestore(proto::Empty {}),
    };
    Reason::CursorExpired(proto::refusal::CursorExpired { floor: Some(floor), restores: Some(restores) })
}

/// `exact` as a reply carries it, its genesis inlined so that it verifies with nothing else, or `SealUnavailable`.
pub fn sealed_exactly(exact: Option<rtdb_log::writer_seal::WriterSeal>, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.filter(|exact| exact.seal.is_some()).ok_or_else(unavailable)?;
    Ok(crate::protocol::seal_evidence::seal_evidence(&exact.genesis, exact.seal.as_ref(), proto::SealKind::Exact))
}

/// An applied submit's Exact evidence as its reply carries it: the seal of the batch holding its frame, genesis
/// inlined, and the inclusion proof of the frame itself under that seal; or `SealUnavailable`.
pub fn frame_sealed_exactly(
    exact: Option<rtdb_log::sealed_frame::SealedFrame>, cut: &proto::Cut,
) -> Outcome<(proto::SealEvidence, proto::FrameEvidence)> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.ok_or_else(unavailable)?;
    let frame = crate::protocol::seal_evidence::frame_evidence(&exact.frame).map_err(|_| unavailable())?;
    Ok((sealed_exactly(Some(exact.witness), cut)?, frame))
}

/// The cut a typed read answered at, as its page names it: its time is absent at the empty prefix.
pub fn read_cut(database: DatabaseId, read: &AdapterRows) -> proto::Cut {
    let position = read.cut.basis.position();
    proto::Cut { database_id: database.to_wire(), position, time_micros: (position > 0).then_some(read.cut.system_time.0) }
}

/// A typed read's one page at `cut`: each query's answer in request order, the definition of each table the queries
/// name, the cut's `evidence` and, when `estimate` asks for it, the read's physical work over `tables`. The live read
/// and the sealed read build their page here, so the two answer alike.
pub async fn typed_read_page(
    cut: proto::Cut, read: &AdapterRows, tables: &[TableRef], evidence: Option<proto::ReadCutEvidence>, estimate: bool,
    witnesses: &[Option<Vec<u8>>], tokens: &rtdb_database::read_tokens::ReadTokens,
) -> Outcome<proto::ReadPage> {
    use rtdb_typed::query::Answer;
    let mut answers = Vec::with_capacity(read.answers.len());
    for (index, answer) in read.answers.iter().enumerate() {
        let resume = match &answer.answer {
            Answer::SectionRows { resume, .. } | Answer::SectionAggregate { resume: Some(resume), .. } => {
                let token = tokens.seal_section_cursor(resume).await.map_err(|error| crate::cell::lifecycle::refusal(&error))?;
                Some(proto::SectionCursor { cut: Some(cut.clone()), token: token.into() })
            }
            _ => None,
        };
        answers.push(answer_to_wire(answer, witnesses.get(index).and_then(Option::as_deref), resume)
            .map_err(|_| Reason::Unavailable(proto::Empty {}))?);
    }
    let preparation = estimate.then(|| preparation(tables, &read.work, read.memory.limit_bytes()));
    let mut defined = std::collections::BTreeSet::new();
    let definitions = read.answers.iter()
        .filter(|answer| defined.insert(answer.def.table.clone()))
        .map(|answer| typed_wire::definition_to_wire(&answer.def, answer.visibility_column.as_deref()))
        .collect();
    Ok(proto::ReadPage {
        cut: Some(cut),
        answers,
        complete: true,
        evidence,
        preparation,
        register_version: read.register.version(),
        register_digest: bytes::Bytes::copy_from_slice(&read.register.digest()),
        definitions,
    })
}

/// One query's answer on the wire: its rows as one Arrow stream under the table's definition, each with its origin
/// and, ranked, its score.
fn answer_to_wire(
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

/// The physical work of a read: what its seeks at the queried places decoded, exactly. A read seeks only the places its
/// queries name, so no figure counts a row at another place, and each query may return at most the versions its seeks
/// decoded. Both the scan and the ordered figure are that seek: no read scans a table whole.
fn preparation(queried: &[TableRef], work: &BTreeMap<TableRef, AdapterWork>, memory: u64) -> proto::PhysicalReadEstimate {
    use proto::{physical_read_estimate::{Compared, Estimate}, work_bound::Bound};

    let unavailable = proto::PhysicalReadEstimate { estimate: Some(Estimate::Unavailable(proto::Empty {})) };
    let pages = work.values().fold(0u64, |total, work| total.saturating_add(work.ordered_pages));
    let decoded = work.values().fold(0u64, |total, work| total.saturating_add(work.ordered_versions));
    let mut rows = 0u64;
    for table in queried {
        let Some(work) = work.get(table) else { return unavailable };
        rows = rows.saturating_add(work.ordered_versions);
    }
    let bound = |bound| Some(proto::WorkBound { bound: Some(bound) });
    let stored = |none_stored: bool| if none_stored { bound(Bound::Exact(0)) } else { bound(Bound::Unknown(proto::Empty {})) };
    let retained = |versions: u64| bound(if versions == 0 { Bound::Exact(0) } else { Bound::UpperBound(memory) });
    let sought = proto::PhysicalWork {
        blocks: bound(Bound::Exact(pages)),
        versions: bound(Bound::Exact(decoded)),
        object_requests: stored(pages == 0),
        object_bytes: stored(pages == 0),
        local_bytes: stored(pages == 0),
        peer_bytes: stored(pages == 0),
        decoded_bytes: stored(decoded == 0),
        retained_bytes: retained(decoded),
    };
    let compared = Compared { scan: Some(sought.clone()), ordered: Some(sought), row_upper_bound: rows, memory_bytes: memory };
    proto::PhysicalReadEstimate { estimate: Some(Estimate::Compared(compared)) }
}

/// The frame identity of a cut: its frame's digest, or genesis at position zero, with the writer's seal of a tip at or
/// above it.
pub fn cut_evidence(frame_digest: Option<[u8; 32]>, sealed: Option<proto::SealEvidence>) -> proto::ReadCutEvidence {
    use proto::read_cut_evidence::{Anchor, Record};
    let anchor = match frame_digest {
        Some(digest) => Anchor::Record(Record { frame_digest: bytes::Bytes::copy_from_slice(&digest) }),
        None => Anchor::Genesis(proto::Empty {}),
    };
    proto::ReadCutEvidence { anchor: Some(anchor), sealed }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_typed::model::TableDef;
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::protocol::interests::Admission;
    use rtdb_value::labels::{LabelScope, ReaderScope};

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

    /// A source with no touches that records the key ranges each table's read asks for.
    #[derive(Default)]
    struct Recording(Mutex<Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)>>);

    #[async_trait::async_trait]
    impl TypedChangeSource for Recording {
        async fn definition(&self, table: &TableName) -> Outcome<Defined> {
            Ok(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false }))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            self.0.lock().unwrap().push((request.table.table.clone(), request.ranges));
            Ok(AdapterChanges::Touches {
                seen: 0, through: 0, touches: Vec::new(), times: BTreeMap::from([(0, Timestamp(0))]),
                memory: Arc::new(rtdb_database::read_files::ReadBudget::new(1024).unwrap()),
            })
        }
    }

    fn selection(name: &str, places: &[&[u8]]) -> rtdb_typed::interest::Selection {
        rtdb_typed::interest::Selection {
            table: TableName::new("public", name).unwrap(),
            places: places.iter().map(|place| place.to_vec()).collect(),
            families: Default::default(),
            filter: None,
            ids_only: false,
        }
    }

    fn place_range(place: &[u8]) -> (Vec<u8>, Option<Vec<u8>>) {
        let start = rtdb_value::place::row_key(place, &[]);
        let mut end = start.clone();
        *end.last_mut().unwrap() += 1;
        (start, Some(end))
    }

    async fn read(interests: &InterestIndex) -> Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)> {
        let source = Recording::default();
        let read = TypedChangesRead { interests, after: 0, through: None, limit_groups: 0 };
        project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap();
        source.0.into_inner().unwrap()
    }

    #[tokio::test]
    async fn a_feed_whose_interests_name_two_places_reads_only_their_keys() {
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        interests.register(2, selection("items", &[b"away"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        assert_eq!(read(&interests).await, vec![("items".to_owned(), vec![place_range(b"away"), place_range(b"home")])]);
    }

    #[tokio::test]
    async fn an_every_place_interest_widens_its_table_to_every_key() {
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        interests.register(2, selection("items", &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        interests.register(3, selection("other", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        assert_eq!(read(&interests).await, vec![
            ("items".to_owned(), Vec::new()),
            ("other".to_owned(), vec![place_range(b"home")]),
        ]);
    }

    /// A source whose one table holds one delete at `home` in batch 1, which a scope reading the label `red` is denied.
    #[derive(Default)]
    struct Labelled(Mutex<Vec<ReaderScope>>);

    #[async_trait::async_trait]
    impl TypedChangeSource for Labelled {
        async fn definition(&self, table: &TableName) -> Outcome<Defined> {
            Ok(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false }))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            let denied = !request.scope.for_table(true).admits(Some(b"blue"));
            self.0.lock().unwrap().push(request.scope);
            let touch = rtdb_database::feeds::AdapterTouch {
                at: 1,
                key: rtdb_value::place::row_key(b"home", b"a"),
                change: AdapterChange::Delete,
                visible: !denied,
                withheld: false,
                latest_erasure: None,
            };
            Ok(AdapterChanges::Touches {
                seen: 1, through: 1, touches: vec![touch], times: BTreeMap::from([(1, Timestamp(7))]),
                memory: Arc::new(rtdb_database::read_files::ReadBudget::new(1024).unwrap()),
            })
        }
    }

    #[tokio::test]
    async fn each_interest_reads_a_touch_only_as_its_own_scope_reads_it() {
        let red = LabelScope { read: [b"red".to_vec()].into(), write: Default::default() };
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        interests.register(2, selection("items", &[b"home"]), Admission::request(ReaderScope::scoped(red.clone())), None).unwrap();
        interests.register(3, selection("items", &[b"home"]), Admission::request(ReaderScope::PublicOnly), None).unwrap();
        let source = Labelled::default();
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0 };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap() else {
            panic!("expected a page")
        };
        assert_eq!(source.0.into_inner().unwrap(), [ReaderScope::Unrestricted, ReaderScope::scoped(red), ReaderScope::PublicOnly], "the table is read once per scope");
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.groups[0].events.iter().map(|event| event.interest).collect::<Vec<_>>(), [1], "the denied scope's interest has no event");
    }
}
