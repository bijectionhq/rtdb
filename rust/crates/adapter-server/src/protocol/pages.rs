//! The typed change feed's projection of a database's touches, shared by the live feed and the sealed feed; the typed
//! read's page, shared by the live read and the sealed read; and the refusals and seals the adapter routes share.
//!
//! A page reads the touches after the cursor of each table an interest reads, under the table's definition: only the
//! key ranges of the interests' places, unless an interest on the table follows every place or a place family, once for
//! each label scope its interests read under. It finds the interests that read each touched row through the feed's
//! interest index, keeps those whose own scope the touch was read under, matches their filters, and pages the events by
//! batch, or returns the marker of the restore the cursor sits in.

use rtdb_adapter_api::typed::{self as typed_wire, changes::InterestChange};
use std::collections::BTreeMap;

use {
    rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterRows},
    rtdb_typed::read::AdapterWork,
};
use rtdb_value::{coord::{DatabaseId, Version}, id::TableRef};
use rtdb_typed::changes::{ChangeAction, ChangeGroup, ChangeLimits, RowChange, group_limit};
use rtdb_typed::model::{Defined, TableName};

use crate::protocol::{
    Outcome, RowChangeResponse, database::to_wire, interests::{InterestIndex, TableRead}, proto::{self, refusal::Reason},
};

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
    pub after_event: Option<&'a proto::ChangeEventPosition>,
    pub event_pages: Option<&'a proto::ChangePageOptions>,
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
                table: name.table_ref(), ranges: ranges.clone(), after: read.after, include_after: read.after_event.is_some(),
                through: read.through, scope: scope.clone(),
            }).await?;
            match changes {
                AdapterChanges::Restored { cap, at, cap_time } => {
                    return Ok(RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) });
                }
                AdapterChanges::Expired { floor, floor_time, last_restore } => {
                    let floor = proto::Cut { database_id: to_wire(database), position: floor, time_micros: floor_time.map(|time| time.0) };
                    return Err(cursor_expired(floor, last_restore));
                }
                // A place that moved owners changes where its touches were read, never which touches the page holds: interests
                // select by place, so the placement events (`placements`) need no re-routing here and the page's wire shape is unchanged.
                AdapterChanges::Touches { seen: table_seen, through: table_through, touches, times: table_times, memory, .. } => {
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
    let mut groups = BTreeMap::<u64, Vec<InterestChange>>::new();
    for (name, scope, touches) in touched {
        let def = &tables[name];
        for touch in touches {
            if touch.at < read.after || (touch.at == read.after && read.after_event.is_none())
                || touch.at > through || touch.withheld || (!touch.visible && touch.before.is_empty())
            {
                continue;
            }
            let (place, id) = rtdb_value::place::split_key(&touch.key).ok_or_else(incomplete)?;
            let into_row = |valid, cells| rtdb_tx::typed::cells::row(def, &touch.key, valid, cells).map_err(|_| incomplete());
            let action = match &touch.change {
                AdapterChange::Put { cells, valid } => ChangeAction::Put(into_row(*valid, cells)?),
                AdapterChange::Delete => ChangeAction::Delete,
                AdapterChange::Erase { .. } | AdapterChange::ErasedImage => ChangeAction::Erased,
            };
            let before = touch.before.iter().map(|(valid, cells)| into_row(*valid, cells)).collect::<Outcome<Vec<_>>>()?;
            let change = RowChange { table: name.clone(), place: place.to_vec(), id: id.to_vec(), before, action };
            for (interest, selection, read_as) in read.interests.reading(name, place) {
                if read_as != scope { continue; }
                if touch.at == read.after && read.after_event.is_some_and(|after| {
                    (touch.event_key.as_slice(), interest) <= (after.event_key.as_ref(), after.interest)
                }) {
                    continue;
                }
                let time = times.get(&touch.at).ok_or_else(incomplete)?;
                if let Some(selected) = change.clone().select(selection, touch.visible, time.0) {
                    let writer_receipt = proto::ChangeWriterReceipt {
                        commit: Some(proto::Cut { database_id: to_wire(database), position: touch.at, time_micros: Some(time.0) }),
                        event_key: touch.event_key.to_vec().into(),
                    };
                    groups.entry(touch.at).or_default().push(InterestChange {
                        interest, change: selected, writer_receipt: Some(writer_receipt),
                    });
                }
            }
        }
    }
    let limit = group_limit(read.limit_groups);
    if groups.len() > limit {
        let last = *groups.keys().nth(limit - 1).expect("a group within the limit");
        groups.retain(|at, _| *at <= last);
        through = last;
    }
    let (groups, last, through_event) = match read.event_pages {
        Some(options) => bounded_groups(groups, &tables, options, through)?,
        None => {
            let groups = groups.into_iter().map(|(at, events)| encode_group(at, events, &tables)).collect::<Outcome<Vec<_>>>()?;
            (groups, through, None)
        }
    };
    let time = times.get(&last).ok_or_else(incomplete)?;
    let page = proto::RowChangePage {
        after: read.after,
        through: Some(proto::Cut { database_id: to_wire(database), position: last, time_micros: (last > 0).then_some(time.0) }),
        groups,
        sealed: None,
        after_event: read.after_event.cloned(),
        through_event,
    };
    Ok(RowChangeResponse::Page(page))
}

fn encode_group(at: u64, events: Vec<InterestChange>, tables: &BTreeMap<TableName, Defined>) -> Outcome<proto::RowChangeGroup> {
    typed_wire::changes::to_wire(ChangeGroup { at: Version(at), events }, tables)
        .map_err(|_| Reason::Unavailable(proto::Empty {}))
}

fn delivery_position(event: &InterestChange) -> (&[u8], u64) {
    (event.writer_receipt.as_ref().expect("projected writer receipt").event_key.as_ref(), event.interest)
}

fn bounded_groups(
    groups: BTreeMap<u64, Vec<InterestChange>>, tables: &BTreeMap<TableName, Defined>,
    options: &proto::ChangePageOptions, through: u64,
) -> Outcome<(Vec<proto::RowChangeGroup>, u64, Option<proto::ChangeEventPosition>)> {
    let limits = ChangeLimits { groups: 0, events: options.limit_events, bytes: options.limit_bytes };
    let mut remaining_events = limits.event_limit();
    let mut remaining_bytes = limits.byte_limit();
    let mut page: Vec<proto::RowChangeGroup> = Vec::new();
    for (at, mut events) in groups {
        events.sort_by(|left, right| delivery_position(left).cmp(&delivery_position(right)));
        events.dedup();
        // A receipt can have several retained fragments. Stop before the entire receipt if its fragments do not fit.
        let boundary = |count: usize| {
            events.get(count).map_or(count, |next| {
                let position = delivery_position(next);
                events[..count].partition_point(|event| delivery_position(event) < position)
            })
        };
        let mut count = boundary(remaining_events.min(events.len()));
        while count > 0 {
            let group = encode_group(at, events[..count].to_vec(), tables)?;
            let bytes = prost::encoding::message::encoded_len(3, &group);
            if bytes > remaining_bytes {
                count = boundary(count / 2);
                continue;
            }
            remaining_bytes -= bytes;
            remaining_events -= count;
            page.push(group);
            if count < events.len() {
                let (event_key, interest) = delivery_position(&events[count - 1]);
                return Ok((page, at, Some(proto::ChangeEventPosition { event_key: event_key.to_vec().into(), interest })));
            }
            break;
        }
        if count == 0 {
            let previous = page.last().ok_or_else(super::verbs::change_feed_bytes_refusal)?.at;
            return Ok((page, previous, None));
        }
    }
    Ok((page, through, None))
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
    proto::Cut { database_id: to_wire(database), position, time_micros: (position > 0).then_some(read.cut.system_time.0) }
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
        answers.push(typed_wire::sealed_answer_to_wire(answer, witnesses.get(index).and_then(Option::as_deref), resume)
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
    proto::ReadCutEvidence { anchor: Some(anchor), sealed, certificate: None }
}

/// [`cut_evidence`] with the certificate of a cut across owners (SHARD-v2 R58), where the read had one.
pub fn certified_cut_evidence(
    frame_digest: Option<[u8; 32]>, sealed: Option<proto::SealEvidence>, certificate: Option<&rtdb_shard::CutCertificate>,
) -> proto::ReadCutEvidence {
    proto::ReadCutEvidence { certificate: certificate.map(certificate_message), ..cut_evidence(frame_digest, sealed) }
}

/// A cut certificate as the wire carries it.
pub fn certificate_message(certificate: &rtdb_shard::CutCertificate) -> proto::CutCertificate {
    proto::CutCertificate {
        version: certificate.version.0,
        mark_w: certificate.mark.w.0,
        mark_grants: certificate.mark.last_grant.iter()
            .map(|(shard, version)| proto::cut_certificate::Grant { shard: shard.0, version: version.0 }).collect(),
        seals: certificate.seals.iter().map(|seal| proto::cut_certificate::OwnerSeal {
            shard: seal.shard.0, epoch: seal.epoch, frontier: seal.frontier.0,
            database: bytes::Bytes::copy_from_slice(&seal.head.database), lsn: seal.head.lsn,
            seal: bytes::Bytes::copy_from_slice(&seal.head.seal),
        }).collect(),
    }
}

/// The certificate a wire message carries, `None` where a field is malformed.
pub fn certificate_of(message: &proto::CutCertificate) -> Option<rtdb_shard::CutCertificate> {
    use rtdb_shard::{CutCertificate, MarkEvidence, OwnerSeal, SealedHead};
    let version = rtdb_value::coord::Version;
    Some(CutCertificate {
        version: version(message.version),
        mark: MarkEvidence {
            w: version(message.mark_w),
            last_grant: message.mark_grants.iter().map(|grant| (rtdb_format::log_record::shard::ShardId(grant.shard), version(grant.version))).collect(),
        },
        seals: message.seals.iter().map(|seal| Some(OwnerSeal {
            shard: rtdb_format::log_record::shard::ShardId(seal.shard), epoch: seal.epoch, frontier: version(seal.frontier),
            head: SealedHead { database: <[u8; 16]>::try_from(seal.database.as_ref()).ok()?, lsn: seal.lsn, seal: seal.seal.to_vec() },
        })).collect::<Option<Vec<_>>>()?,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_typed::model::TableDef;
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::protocol::interests::Admission;
    use rtdb_value::labels::{LabelScope, ReaderScope};

    // SHARD-v2 R58 (unrun): a cut certificate survives the wire, and a malformed database id is refused rather than guessed.
    #[test]
    fn a_cut_certificate_round_trips_the_wire_and_a_short_database_id_does_not() {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_shard::{CutCertificate, MarkEvidence, OwnerSeal, SealedHead};
        let certificate = CutCertificate {
            version: rtdb_value::coord::Version(20),
            mark: MarkEvidence { w: rtdb_value::coord::Version(24), last_grant: [(ShardId(1), rtdb_value::coord::Version(18))].into() },
            seals: vec![OwnerSeal {
                shard: ShardId(1), epoch: 2, frontier: rtdb_value::coord::Version(19),
                head: SealedHead { database: [5; 16], lsn: 9, seal: vec![1, 2, 3] },
            }],
        };
        let message = certificate_message(&certificate);
        assert_eq!(certificate_of(&message), Some(certificate.clone()));
        let evidence = certified_cut_evidence(Some([7; 32]), None, Some(&certificate));
        assert_eq!(evidence.certificate.as_ref().and_then(certificate_of), Some(certificate));
        assert!(cut_evidence(None, None).certificate.is_none(), "a read of one shard carries none");
        let mut short = message;
        short.seals[0].database = bytes::Bytes::from_static(&[1, 2]);
        assert_eq!(certificate_of(&short), None);
    }

    /// A source with no touches that records the key ranges each table's read asks for.
    #[derive(Default)]
    struct Recording(Mutex<Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)>>);

    #[async_trait::async_trait]
    impl TypedChangeSource for Recording {
        async fn definition(&self, table: &TableName) -> Outcome<Defined> {
            Ok(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false, place_by: None }))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            self.0.lock().unwrap().push((request.table.table.clone(), request.ranges));
            Ok(AdapterChanges::Touches {
                seen: 0, through: 0, touches: Vec::new(), times: BTreeMap::from([(0, Timestamp(0))]),
                memory: Arc::new(rtdb_database::read_files::ReadBudget::new(1024).unwrap()), placements: Vec::new(),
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
        let read = TypedChangesRead { interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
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
    struct Labelled(Mutex<Vec<ReaderScope>>, u8);

    #[async_trait::async_trait]
    impl TypedChangeSource for Labelled {
        async fn definition(&self, table: &TableName) -> Outcome<Defined> {
            Ok(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false, place_by: None }))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            let denied = !request.scope.for_table(true).admits(Some(b"blue"));
            self.0.lock().unwrap().push(request.scope);
            let touches = (1..=self.1.max(1)).rev().map(|id| rtdb_database::feeds::AdapterTouch {
                at: 1,
                event_key: [id; 32],
                key: rtdb_value::place::row_key(b"home", &[id]),
                change: AdapterChange::Delete,
                before: Vec::new(),
                visible: !denied,
                withheld: false,
                latest_erasure: None,
            }).collect();
            Ok(AdapterChanges::Touches {
                seen: 1, through: 1, touches, times: BTreeMap::from([(1, Timestamp(7))]),
                memory: Arc::new(rtdb_database::read_files::ReadBudget::new(1024).unwrap()), placements: Vec::new(),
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
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap() else {
            panic!("expected a page")
        };
        assert_eq!(source.0.into_inner().unwrap(), [ReaderScope::Unrestricted, ReaderScope::scoped(red), ReaderScope::PublicOnly], "the table is read once per scope");
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.groups[0].events.iter().map(|event| event.interest).collect::<Vec<_>>(), [1], "the denied scope's interest has no event");
        let receipt = page.groups[0].events[0].writer_receipt.as_ref().unwrap();
        assert_eq!(receipt.event_key.as_ref(), &[1; 32]);
        assert_eq!(receipt.commit.as_ref().unwrap().position, 1);
    }

    #[tokio::test]
    async fn hosted_changes_bound_count_and_bytes_inside_one_commit() {
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        interests.register(2, selection("items", &[b"home"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        let source = Labelled(Mutex::default(), 3);
        let database = DatabaseId([1; 16]);
        let limits = proto::ChangePageOptions { limit_events: 1, ..Default::default() };
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(&limits) };
        let RowChangeResponse::Page(first) = project_typed_changes(&source, database, read).await.unwrap()
            else { panic!("first fragment") };
        let first_event = &first.groups[0].events[0];
        assert_eq!((first_event.id.as_ref(), first_event.interest), (&[1][..], 1));
        let after = first.through_event.as_ref().unwrap();
        assert_eq!(after.event_key, first_event.writer_receipt.as_ref().unwrap().event_key);

        let bytes = prost::encoding::message::encoded_len(3, &first.groups[0]) as u32;
        let limits = proto::ChangePageOptions { limit_bytes: bytes, ..Default::default() };
        let resume = TypedChangesRead { interests: &interests, after: 1, through: Some(1), limit_groups: 0, after_event: Some(after), event_pages: Some(&limits) };
        let RowChangeResponse::Page(next) = project_typed_changes(&source, database, resume).await.unwrap()
            else { panic!("resumed fragment") };
        assert_eq!(next.after_event.as_ref(), Some(after));
        assert_eq!(next.through.as_ref().unwrap().position, 1);
        assert_eq!(next.groups[0].events.len(), 1);
        assert_eq!(next.groups[0].events[0].interest, 2);
        assert_eq!(next.groups[0].events[0].writer_receipt, first_event.writer_receipt);
        assert_eq!(next.through_event.as_ref().unwrap().interest, 2);
    }
}
