use std::{collections::VecDeque, sync::Arc};

use bytes::Bytes;
use futures::{StreamExt, executor::block_on};
use parking_lot::Mutex;
use prost::Message;
use rtdb_adapter_api::data::v1::{
    self as wire, answer::{Answer, Rows}, edep_evidence::Observation::{self, Base, NoneThrough}, read_reply::Outcome,
    refusal::{LimitKind, Reason},
};
use rtdb_typed::{
    model::{TableName, Value},
    query::ValidSelect,
};
use rtdb_value::{coord::{Cut, DatabaseId}, timestamp::Timestamp};

use super::{*, admission::Admitted, refusal::ERASED_SINCE_BASIS};

fn request() -> Asked<'static> { Asked { database: DatabaseId([7; 16]), at: Version(9), after: None } }

fn after(cursor: &Keyset) -> Asked<'_> { Asked { after: Some(cursor), ..request() } }

fn evidence(observation: Observation) -> Option<wire::EdepEvidence> {
    Some(wire::EdepEvidence { observation: Some(observation) })
}

fn footprint(edep_evidence: Option<wire::EdepEvidence>) -> Option<wire::ReadFootprint> {
    Some(wire::ReadFootprint { edep_evidence, ..Default::default() })
}

fn page(observation: Observation) -> wire::ReadPage {
    let edep_evidence = evidence(observation);
    let rows = Rows {
        arrow_ipc: Bytes::from_static(b"ipc"),
        footprint: footprint(edep_evidence.clone()),
        ..Default::default()
    };
    wire::ReadPage {
        cut: Some(wire::Cut { database_id: vec![7; 16].into(), position: Some(9), time_micros: Some(4) }),
        complete: true,
        answers: vec![wire::Answer {
            answer: Some(Answer::Rows(rows)),
            summary_footprint: footprint(edep_evidence.clone()),
            ..Default::default()
        }],
        edep_evidence,
        ..Default::default()
    }
}

fn rows(page: &mut wire::ReadPage) -> &mut Rows {
    let Some(Answer::Rows(rows)) = &mut page.answers[0].answer else { panic!("expected Rows") };
    rows
}

fn reply(outcome: Outcome) -> wire::ReadReply {
    wire::ReadReply { database_id: vec![7; 16].into(), outcome: Some(outcome) }
}

/// What the wire keeps of a reply is all that the reader judges.
fn judge(asked: &Asked<'_>, reply: wire::ReadReply) -> Result<Admitted, ReadError> {
    match asked.admit(wire::ReadReply::decode(reply.encode_to_vec().as_slice()).unwrap())? {
        Reply::Page(page) => Ok(page),
        Reply::Refused(refusal) => Err(refusal.into()),
    }
}

fn admit(page: wire::ReadPage) -> Result<Admitted, ReadError> { judge(&request(), reply(Outcome::Page(page))) }

fn keyset(cursor: &Keyset) -> wire::Keyset { typed::keyset_to_wire(cursor) }

#[test]
fn a_present_footprint_must_repeat_the_exact_observation_even_for_absence() {
    assert_eq!(admit(page(Base(0))).unwrap().custody, Some(0));
    assert_eq!(admit(page(Base(u64::MAX))).unwrap().custody, Some(u64::MAX));
    assert_eq!(admit(page(NoneThrough(9))).unwrap().custody, None);
    for observation in [Base(0), NoneThrough(9), NoneThrough(10)] {
        assert!(admit(page(observation.clone())).is_ok());
        let mut no_footprints = page(observation.clone());
        rows(&mut no_footprints).footprint = None;
        no_footprints.answers[0].summary_footprint = None;
        assert!(admit(no_footprints).is_ok());
        for other in [None, Some(wire::EdepEvidence::default()), evidence(Base(8)), evidence(NoneThrough(11))] {
            let mut answer = page(observation.clone());
            rows(&mut answer).footprint = footprint(other.clone());
            assert!(admit(answer).is_err());
            let mut summary = page(observation.clone());
            summary.answers[0].summary_footprint = footprint(other);
            assert!(admit(summary).is_err());
        }
    }
    let mut short = page(NoneThrough(8));
    assert_eq!(admit(short.clone()), Err(ReadError::Protocol("missing or insufficient custody observation")));
    short.evidence.get_or_insert_with(Default::default).certificate = Some(Default::default());
    assert_eq!(admit(short), Err(ReadError::Protocol("unknown custody opening")));
    let mut missing = page(Base(0));
    missing.edep_evidence = None;
    assert!(admit(missing).is_err());
}

#[test]
fn a_foreign_reply_cannot_report_a_refusal_or_a_missing_outcome() {
    let read = request();
    let deliver = |id: u8, outcome| {
        let reply = wire::ReadReply { database_id: vec![id; 16].into(), outcome };
        judge(&read, reply)
    };
    let refusal = Some(Outcome::Refusal(wire::Refusal {
        reason: Some(Reason::ReadOvertaken(wire::Empty {})),
        effect: wire::refusal::Effect::NotApplied as i32,
        ..Default::default()
    }));
    assert_eq!(deliver(8, refusal.clone()), Err(ReadError::SelectionUnavailable));
    assert_eq!(deliver(8, None), Err(ReadError::SelectionUnavailable));
    assert_eq!(deliver(7, refusal), Err(ReadError::ErasedSinceBasis));
    assert_eq!(deliver(7, None), Err(ReadError::Protocol("ReadReply has no outcome")));
}

#[test]
fn genesis_must_match_the_selected_version_before_checking_the_timestamp() {
    let mut genesis = page(NoneThrough(0));
    let cut = genesis.cut.as_mut().unwrap();
    cut.position = Some(0);
    cut.time_micros = Some(0);
    assert_eq!(admit(genesis.clone()), Err(ReadError::SelectionUnavailable));
    let read = Asked { at: Version(0), ..request() };
    assert_eq!(judge(&read, reply(Outcome::Page(genesis.clone()))),
        Err(ReadError::Protocol("genesis cannot have a commit time")));
    genesis.cut.as_mut().unwrap().time_micros = None;
    assert_eq!(judge(&read, reply(Outcome::Page(genesis))).unwrap().cut.basis.version(), Version(0));
}

#[test]
fn witness_and_shape_checks_precede_exposing_the_rows_payload() {
    let mut invalid = page(Base(3));
    rows(&mut invalid).arrow_ipc = Bytes::new();
    assert_eq!(admit(invalid), Err(ReadError::Protocol("invalid PrimaryRows answer")));
    let mut count = page(Base(3));
    count.answers[0].answer = Some(Answer::Count(7));
    assert_eq!(admit(count.clone()), Err(ReadError::Protocol("expected a Rows answer")));
    count.answers[0].summary_footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert_eq!(admit(count), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
    let mut valid = page(Base(3));
    let after = Keyset(vec![Value::Binary(vec![1, 0])]);
    rows(&mut valid).resume = Some(keyset(&after));
    let payload = admit(valid).unwrap();
    assert_eq!(payload.arrow_ipc, Bytes::from_static(b"ipc"));
    assert_eq!(payload.resume, Some(after));
}

#[test]
fn an_ordinary_resume_cannot_hide_a_ranked_cursor_or_an_unwitnessed_footprint() {
    let next = Keyset(vec![Value::Binary(vec![1])]);
    let mut ranked = page(NoneThrough(9));
    rows(&mut ranked).resume = Some(keyset(&next));
    rows(&mut ranked).ranked_resume = Some(Default::default());
    assert_eq!(admit(ranked.clone()), Err(ReadError::Protocol("invalid PrimaryRows answer")));
    rows(&mut ranked).footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert_eq!(admit(ranked.clone()), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
    rows(&mut ranked).ranked_resume = None;
    assert_eq!(admit(ranked), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
}

#[test]
fn another_cut_and_incomplete_or_ranked_answers_are_refused() {
    for database_id in [vec![7; 15], vec![7; 17], vec![8; 16]] {
        let reply = wire::ReadReply { database_id: database_id.into(), outcome: None };
        assert_eq!(judge(&request(), reply), Err(ReadError::SelectionUnavailable));
    }
    let mut foreign = page(Base(3));
    foreign.cut.as_mut().unwrap().database_id = vec![8; 16].into();
    assert_eq!(admit(foreign), Err(ReadError::SelectionUnavailable));
    let mut unopened = page(Base(3));
    unopened.evidence.get_or_insert_with(Default::default).certificate = Some(Default::default());
    assert_eq!(admit(unopened), Err(ReadError::Protocol("unknown custody opening")));
    let mut wrong = page(Base(3));
    wrong.cut.as_mut().unwrap().position = Some(8);
    assert_eq!(admit(wrong), Err(ReadError::SelectionUnavailable));
    let mut absent = page(Base(3));
    absent.cut.as_mut().unwrap().position = None;
    assert!(admit(absent).is_err());
    let mut incomplete = page(Base(3));
    incomplete.complete = false;
    assert!(admit(incomplete).is_err());
    let mut unwitnessed = page(Base(3));
    rows(&mut unwitnessed).footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert!(admit(unwitnessed).is_err());
    let mut ranked = page(Base(3));
    rows(&mut ranked).ranked_meta = Some(Default::default());
    assert!(admit(ranked).is_err());
    let mut extra = page(Base(3));
    extra.answers.push(extra.answers[0].clone());
    assert!(admit(extra).is_err());
}

#[test]
fn an_invalid_predecessor_cannot_restart_a_scan_at_the_first_cursor() {
    let next = Keyset(vec![Value::Binary(vec![1])]);
    let mut page = page(Base(3));
    rows(&mut page).resume = Some(keyset(&next));
    let told = reply(Outcome::Page(page));
    assert_eq!(judge(&request(), told.clone()).unwrap().resume, Some(next.clone()));
    for values in [vec![], vec![Value::Binary(vec![])], vec![Value::Id(vec![0])]] {
        assert_eq!(judge(&after(&Keyset(values)), told.clone()), Err(ReadError::Protocol("malformed PrimaryRows resume keyset")));
    }
    assert_eq!(judge(&after(&next), told), Err(ReadError::Protocol("PrimaryRows resume cursor did not advance")));
}

#[test]
fn an_empty_window_can_advance_by_time_but_cannot_repeat_or_change_key_shape() {
    let cursor = |start: Option<i64>| {
        let mut values = vec![Value::Binary(vec![1])];
        values.extend(start.map(Value::Timestamp));
        Keyset(values)
    };
    let first = cursor(Some(0));
    let read = after(&first);
    for (time, valid) in [(Some(1), true), (Some(0), false), (Some(-1), false), (None, false)] {
        let mut page = page(Base(3));
        rows(&mut page).resume = Some(keyset(&cursor(time)));
        assert_eq!(judge(&read, reply(Outcome::Page(page))).is_ok(), valid);
    }
}

#[test]
fn a_zero_byte_extends_a_cursor_even_when_valid_time_goes_backwards() {
    let cursor = |key, start| Keyset(vec![Value::Binary(key), Value::Timestamp(start)]);
    let first = cursor(vec![1], i64::MAX);
    let read = after(&first);
    for (key, valid) in [(vec![1, 0], true), (vec![0, 255], false), (vec![1], false)] {
        let mut page = page(Base(3));
        rows(&mut page).resume = Some(keyset(&cursor(key, i64::MIN)));
        assert_eq!(judge(&read, reply(Outcome::Page(page))).is_ok(), valid);
    }
}

#[test]
fn primary_rows_separates_lost_selections_from_retryable_routes() {
    let read = |reason| ReadError::from(wire::Refusal {
        reason: Some(reason), effect: wire::refusal::Effect::NotApplied as i32, ..Default::default()
    });
    for reason in [
        Reason::BasisRetired(Default::default()), Reason::HistoryTruncated(Default::default()),
        Reason::IncompleteHistory(Default::default()), Reason::Gone(Default::default()),
        Reason::UnknownTable(Default::default()), Reason::CutRetired(Default::default()),
        Reason::CutUnsealable(Default::default()), Reason::Undone(Default::default()),
    ] {
        assert_eq!(read(reason), ReadError::SelectionUnavailable);
    }
    for (reason, name) in [
        (Reason::Unavailable(Default::default()), "unavailable"),
        (Reason::Overloaded(Default::default()), "overloaded"),
        (Reason::NotWriter(Default::default()), "not_writer"),
        (Reason::Redirect(Default::default()), "redirect"),
        (Reason::SealUnavailable(Default::default()), "seal_unavailable"),
        (Reason::Suspended(Default::default()), "suspended"),
        (Reason::NotResident(Default::default()), "not_resident"),
        (Reason::Moved(Default::default()), "moved"),
        (Reason::SpanBusy(Default::default()), "span_busy"),
    ] {
        assert_eq!(read(reason), ReadError::Transient(name));
    }
    assert_eq!(read(Reason::Forbidden(Default::default())), ReadError::Unauthorized("forbidden"));
    assert_eq!(read(Reason::Unauthorized(Default::default())), ReadError::Unauthorized("unauthorized"));
    assert_eq!(read(Reason::Internal(Default::default())), ReadError::Other);
    let exhausted = read(Reason::RowPageUnbounded(Default::default()));
    assert_eq!(exhausted, ReadError::RowPageUnbounded);
    assert!(!exhausted.page_size_exceeded());
    assert_eq!(ReadStatus::decode(&ReadStatus::encode_row_page_unbounded()), Ok(ReadStatus::RowPageUnbounded));
}

#[test]
fn only_an_admitted_refusal_can_reduce_the_page_size() {
    use wire::refusal::{Effect, LimitExceeded};

    let admit = |refusal| judge(&request(), reply(Outcome::Refusal(refusal))).unwrap_err();
    let valid = wire::Refusal {
        reason: Some(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::PageBytes as i32, limit: Some(11), ..Default::default()
        })),
        effect: Effect::NotApplied as i32,
        ..Default::default()
    };
    assert!(admit(valid.clone()).page_size_exceeded());
    for edep_evidence in [evidence(Base(0)), evidence(NoneThrough(0)), evidence(Base(u64::MAX))] {
        assert!(admit(wire::Refusal { edep_evidence, ..valid.clone() }).page_size_exceeded());
    }
    for kind in [i32::MIN, 0, LimitKind::PageSize as i32, i32::MAX] {
        assert!(!(ReadError::LimitExceeded { kind, limit: Some(11) }).page_size_exceeded());
    }
    for malformed in [
        wire::Refusal { edep_evidence: Some(wire::EdepEvidence::default()), ..valid.clone() },
        wire::Refusal { effect: 0, ..valid.clone() },
        wire::Refusal { effect: i32::MAX, ..valid.clone() },
        wire::Refusal { effect: Effect::MayHaveApplied as i32, ..valid.clone() },
        wire::Refusal { recorded_cut: Some(wire::Cut::default()), ..valid.clone() },
        wire::Refusal { work: vec![Default::default()], ..valid },
    ] {
        assert!(matches!(admit(malformed), ReadError::Protocol(_)));
    }
}

#[test]
fn erasure_and_byte_limits_survive_refusal_admission() {
    let refusal = |reason| judge(&request(), reply(Outcome::Refusal(wire::Refusal {
        reason: Some(reason), effect: wire::refusal::Effect::NotApplied as i32, ..Default::default()
    }))).unwrap_err();
    assert_eq!(refusal(Reason::ReadOvertaken(wire::Empty {})), ReadError::ErasedSinceBasis);
    let busy = |code: &str| refusal(Reason::Busy(wire::refusal::Busy { code: code.into(), ..Default::default() }));
    let erased = ERASED_SINCE_BASIS;
    assert_eq!(busy(erased), ReadError::ErasedSinceBasis);
    let extended = format!("{erased}-other");
    assert_eq!(busy(&extended), ReadError::Busy(extended.clone()));
    let status = ReadStatus::encode_busy(&extended, erased);
    assert!(matches!(ReadStatus::decode(&status), Ok(ReadStatus::Other { .. })));
    for kind in [LimitKind::PageBytes, LimitKind::MessageSize, LimitKind::MemoryBudget] {
        let error = refusal(Reason::LimitExceeded(wire::refusal::LimitExceeded { kind: kind as i32, ..Default::default() }));
        assert_eq!(error.page_size_exceeded(), kind != LimitKind::MemoryBudget);
    }
    let delivery = wire::refusal::FeedItemPosition {
        position: Some(wire::refusal::feed_item_position::Position::Cell(
            wire::refusal::feed_item_position::Cell {
                database_id: vec![7; 16].into(), head_version: 2, source_id: 3, source_sequence: 4,
            },
        )),
    };
    for (kind, feed_item) in [
        (99999, None),
        (LimitKind::PageBytes as i32, Some(wire::refusal::FeedItemPosition::default())),
        (LimitKind::MessageSize as i32, Some(delivery.clone())),
        (LimitKind::PageBytes as i32, Some(delivery)),
    ] {
        let error = refusal(Reason::LimitExceeded(wire::refusal::LimitExceeded { kind, limit: Some(11), feed_item }));
        assert!(matches!(error, ReadError::Protocol(_)));
        assert!(!error.page_size_exceeded());
    }
    let error = rtdb_value::error::Anomaly::from_code(rtdb_value::error::ERASED_SINCE_BASIS, "erased");
    let bytes = rtdb_wire::error_codec::encode_error_bytes(&error);
    assert!(matches!(ReadStatus::decode(&bytes), Ok(ReadStatus::ErasedSinceBasis { .. })));
}

#[test]
fn both_transports_keep_the_exact_busy_name_separate_from_the_message() {
    let erased = ERASED_SINCE_BASIS;
    for code in [format!("{erased}é"), format!("x{erased}"), erased.to_uppercase()] {
        let refusal = wire::Refusal {
            reason: Some(Reason::Busy(wire::refusal::Busy { code: code.clone(), ..Default::default() })),
            effect: wire::refusal::Effect::NotApplied as i32,
            ..Default::default()
        };
        let direct = judge(&request(), reply(Outcome::Refusal(refusal)));
        assert_eq!(direct, Err(ReadError::Busy(code.clone())));
        let status = ReadStatus::encode_busy(&code, erased);
        assert_eq!(ReadStatus::decode(&status), Ok(ReadStatus::Other {
            message: Some(erased.to_owned()), busy_code: Some(code),
        }));
    }
}

#[test]
fn flight_status_preserves_a_proxied_refusal_without_inferring_it_from_the_message() {
    let bytes = ReadStatus::encode_busy(ERASED_SINCE_BASIS, "basis changed");
    assert_eq!(ReadStatus::decode(&bytes), Ok(ReadStatus::ErasedSinceBasis { message: Some("basis changed".into()) }));
    let ordinary = ReadStatus::encode_busy("rtdb.error/busy", ERASED_SINCE_BASIS);
    assert!(matches!(ReadStatus::decode(&ordinary), Ok(ReadStatus::Other { .. })));
    let misleading = ReadStatus::encode_busy("rtdb.error/busy", "Row storage work exhausted");
    assert!(matches!(ReadStatus::decode(&misleading), Ok(ReadStatus::Other { .. })));
    let forwarded = ReadStatus::encode_row_page_unbounded();
    let detail = rtdb_wire::error_codec::decode_error_bytes(&forwarded).unwrap();
    assert!(matches!(detail.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::RowPageUnbounded)));
}

#[test]
fn the_summary_precedes_every_present_join_fusion_or_section_footprint() {
    let stated = |n| footprint(evidence(Base(n)));
    let rows = |n| Rows { footprint: stated(n), ..Default::default() };
    let component = |n| wire::answer::fused::Component { footprint: stated(n), ..Default::default() };
    let answer = |arm| wire::Answer { summary_footprint: stated(1), answer: Some(arm), ..Default::default() };
    let joined = answer(Answer::Joined(wire::answer::Joined {
        left: Some(rows(2)),
        right: vec![rows(3), Rows::default(), rows(4)],
        ..Default::default()
    }));
    let fused = answer(Answer::Fused(wire::answer::Fused {
        footprint: stated(2),
        components: vec![component(3), Default::default(), component(4)],
        ..Default::default()
    }));
    let section = answer(Answer::SectionPage(wire::answer::SectionPage {
        fragment: Some(wire::answer::section_page::Fragment::Rows(rows(2))),
        ..Default::default()
    }));
    for (reply, count) in [(joined, 4), (fused, 4), (section, 2), (answer(Answer::Count(7)), 1)] {
        let expected = (1..=count).filter_map(stated).collect::<Vec<_>>();
        assert!(reply.stated_footprints().eq(expected.iter()));
    }
}

#[test]
fn unwitnessed_answers_cannot_hide_a_recipe_in_a_fusion_component() {
    let mut answer = wire::Answer::default();
    assert!(answer.agrees_on_witness(true));
    answer.answer = Some(Answer::Fused(wire::answer::Fused {
        components: vec![wire::answer::fused::Component {
            answer_recipe: Bytes::from_static(b"recipe"),
            ..Default::default()
        }],
        ..Default::default()
    }));
    assert!(!answer.agrees_on_witness(true));
    assert!(answer.agrees_on_witness(false));
}

#[test]
fn flight_status_distinguishes_a_missing_selection_from_a_missing_object() {
    use rtdb_value::error::{Anomaly, IncorrectKind, Kind, NotFoundKind};
    let status = |kind: Kind| {
        let detail = Anomaly::from_code(kind.code(), "missing");
        ReadStatus::decode(&rtdb_wire::error_codec::encode_error_bytes(&detail))
    };
    let message = IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::MessageSize);
    assert_eq!(status(Kind::Incorrect(message)), Ok(ReadStatus::MessageSize));
    assert_eq!(status(Kind::Incorrect(IncorrectKind::UnknownBasis)), Ok(ReadStatus::SelectionUnavailable));
    assert_eq!(status(Kind::NotFound(NotFoundKind::CutRetired)), Ok(ReadStatus::SelectionUnavailable));
    assert!(matches!(status(Kind::NotFound(NotFoundKind::MissingObject)), Ok(ReadStatus::Other { .. })));
}

#[test]
fn only_system_time_changes_what_a_page_requires() {
    assert_eq!(request_step::required_features(Some(()), false), Some(((), "typed.primary-rows")));
    assert_eq!(request_step::required_features(Some(()), true), Some(((), "typed.primary-rows,typed.primary-rows-system-from")));
}

/// Answers from a script, and keeps what it was asked for.
struct Script {
    answers: Mutex<VecDeque<Result<Fetched, Anomaly>>>,
    asked: Mutex<Vec<(u32, Option<Keyset>)>>,
}

impl Script {
    fn of(answers: impl IntoIterator<Item = Result<Fetched, Anomaly>>) -> Self {
        Self { answers: Mutex::new(answers.into_iter().collect()), asked: Mutex::default() }
    }

    fn read(&self, page_rows: u32) -> Vec<Result<Version, Anomaly>> {
        let scan = ArrowScan { page_rows, ..scan() };
        block_on(read_arrow_stream(self, scan).map(|page| page.map(|page| page.cut.basis.version())).collect())
    }
}

#[async_trait]
impl ArrowPages for Script {
    async fn arrow_page(&self, _: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        self.asked.lock().push((rows, after.cloned()));
        self.answers.lock().pop_front().unwrap()
    }
}

fn scan() -> ArrowScan {
    let table = TableName { schema: "app".into(), name: "items".into() };
    let predicate = Predicate { table, places: Default::default(), families: Default::default(), valid: ValidSelect::All, filter: None };
    ArrowScan::of(Version(9), predicate, Projection::All)
}

fn key(byte: u8) -> Keyset { Keyset(vec![Value::Binary(vec![byte])]) }

fn fetched(at: u64, resume: Option<Keyset>) -> Result<Fetched, Anomaly> {
    let cut = TimedCut { basis: Cut::new([7; 16], at), system_time: Timestamp(4) };
    Ok(Fetched::Page { page: ArrowPage { cut, batches: Vec::new(), custody: Custody::Unstated }, resume })
}

fn too_large() -> Result<Fetched, Anomaly> { Ok(Fetched::TooLarge(rtdb_typed::errors::read_page_bytes_exceeded(10))) }

#[test]
fn a_page_that_is_too_large_is_asked_for_again_at_the_same_cursor_with_half_its_rows() {
    let source = Script::of([fetched(9, Some(key(1))), too_large(), too_large(), fetched(9, Some(key(2))), fetched(9, None)]);
    assert_eq!(source.read(8), [Ok(Version(9)), Ok(Version(9)), Ok(Version(9))]);
    assert_eq!(*source.asked.lock(), [(8, None), (8, Some(key(1))), (4, Some(key(1))), (2, Some(key(1))), (2, Some(key(2)))]);
}

#[test]
fn one_row_that_is_too_large_ends_the_stream() {
    let source = Script::of([too_large(), too_large()]);
    let read = source.read(2);
    assert!(matches!(read.as_slice(), [Err(anomaly)] if super::too_large(anomaly)), "{read:?}");
}

#[test]
fn another_cut_or_a_cursor_that_stands_still_ends_the_stream() {
    for answers in [vec![fetched(8, None)], vec![fetched(9, Some(key(1))), fetched(9, Some(key(1)))]] {
        let source = Script::of(answers);
        let read = source.read(0);
        assert!(read.last().is_some_and(Result::is_err), "{read:?}");
        assert!(source.answers.lock().is_empty());
    }
}

#[test]
fn a_shared_source_can_be_read_through_its_pointer() {
    let source: Arc<dyn ArrowPages> = Arc::new(Script::of([fetched(9, None)]));
    assert_eq!(block_on(read_arrow_stream(&*source, scan()).count()), 1);
}
