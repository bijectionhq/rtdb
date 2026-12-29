use rtdb_value::error::public;
use bytes::Bytes;
use prost::Message;
use rtdb_adapter_api::v1::query_frame::Outcome;
use rtdb_adapter_api::v1::tables::{
    self as wire, answer::{Answer, Rows},
    Reason, refusal::{LimitKind},
};
use rtdb_schema::model::Value;
use rtdb_storage_encoding::coord::{DatabaseId, Version};

use super::{*, admission::Admitted, refusal::ERASED_SINCE_BASIS};

fn request() -> Asked<'static> { Asked { database: DatabaseId([7; 16]), at: Version(9), after: None } }

fn after(cursor: &Keyset) -> Asked<'_> { Asked { after: Some(cursor), ..request() } }

fn page() -> wire::ReadPage {
    let rows = Rows {
        arrow_ipc: Bytes::from_static(b"ipc"),
        footprint: Some(wire::ReadFootprint::default()),
        ..Default::default()
    };
    wire::ReadPage {
        cut: Some(wire::Cut { database_id: vec![7; 16].into(), position: Some(9), time_micros: Some(4) }),
        complete: true,
        answers: vec![wire::Answer {
            answer: Some(Answer::Rows(rows)),
            summary_footprint: Some(wire::ReadFootprint::default()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn rows(page: &mut wire::ReadPage) -> &mut Rows {
    let Some(Answer::Rows(rows)) = &mut page.answers[0].answer else { panic!("expected Rows") };
    rows
}

fn reply(outcome: Outcome) -> rtdb_adapter_api::v1::QueryFrame {
    rtdb_adapter_api::v1::QueryFrame { database_id: vec![7; 16].into(), outcome: Some(outcome) }
}

/// What the wire keeps of a reply is all that the reader judges.
fn judge(asked: &Asked<'_>, reply: rtdb_adapter_api::v1::QueryFrame) -> Result<Admitted, ReadError> {
    match asked.admit(rtdb_adapter_api::v1::QueryFrame::decode(reply.encode_to_vec().as_slice()).unwrap())? {
        Reply::Page(page) => Ok(page),
        Reply::Refused(refusal) => Err(refusal.into()),
    }
}

fn admit(page: wire::ReadPage) -> Result<Admitted, ReadError> { judge(&request(), reply(Outcome::Page(page))) }

fn keyset(cursor: &Keyset) -> wire::Keyset { typed::keyset_to_wire(cursor) }

#[test]
fn a_foreign_reply_cannot_report_a_refusal_or_a_missing_outcome() {
    let read = request();
    let deliver = |id: u8, outcome| {
        let reply = rtdb_adapter_api::v1::QueryFrame { database_id: vec![id; 16].into(), outcome };
        judge(&read, reply)
    };
    let refusal = Some(Outcome::Refusal(wire::Refusal::from_reason(Reason::ReadOvertaken(wire::Empty {}), wire::refusal::Effect::NotApplied as i32)));
    assert_eq!(deliver(8, refusal.clone()), Err(ReadError::SelectionUnavailable));
    assert_eq!(deliver(8, None), Err(ReadError::SelectionUnavailable));
    assert_eq!(deliver(7, refusal), Err(ReadError::ErasedSinceBasis));
    assert_eq!(deliver(7, None), Err(ReadError::Protocol("ReadReply has no outcome")));
}

#[test]
fn genesis_must_match_the_selected_version_before_checking_the_timestamp() {
    let mut genesis = page();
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
    let mut invalid = page();
    rows(&mut invalid).arrow_ipc = Bytes::new();
    assert_eq!(admit(invalid), Err(ReadError::Protocol("invalid PrimaryRows answer")));
    let mut count = page();
    count.answers[0].answer = Some(Answer::Count(7));
    assert_eq!(admit(count.clone()), Err(ReadError::Protocol("expected a Rows answer")));
    count.answers[0].summary_footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert_eq!(admit(count), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
    let mut valid = page();
    let after = Keyset(vec![Value::Binary(vec![1, 0])]);
    rows(&mut valid).resume = Some(keyset(&after));
    let payload = admit(valid).unwrap();
    assert_eq!(payload.arrow_ipc, Bytes::from_static(b"ipc"));
    assert_eq!(payload.resume, Some(after));
}

#[test]
fn an_ordinary_resume_cannot_hide_a_ranked_cursor_or_an_unwitnessed_footprint() {
    let next = Keyset(vec![Value::Binary(vec![1])]);
    let mut ranked = page();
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
        let reply = rtdb_adapter_api::v1::QueryFrame { database_id: database_id.into(), outcome: None };
        assert_eq!(judge(&request(), reply), Err(ReadError::SelectionUnavailable));
    }
    let mut foreign = page();
    foreign.cut.as_mut().unwrap().database_id = vec![8; 16].into();
    assert_eq!(admit(foreign), Err(ReadError::SelectionUnavailable));
    let mut unopened = page();
    unopened.evidence.get_or_insert_with(Default::default).certificate = Some(Default::default());
    assert_eq!(admit(unopened), Err(ReadError::Protocol("unknown cut opening")));
    let mut wrong = page();
    wrong.cut.as_mut().unwrap().position = Some(8);
    assert_eq!(admit(wrong), Err(ReadError::SelectionUnavailable));
    let mut absent = page();
    absent.cut.as_mut().unwrap().position = None;
    assert!(admit(absent).is_err());
    let mut incomplete = page();
    incomplete.complete = false;
    assert!(admit(incomplete).is_err());
    let mut unwitnessed = page();
    rows(&mut unwitnessed).footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert!(admit(unwitnessed).is_err());
    let mut ranked = page();
    rows(&mut ranked).ranked_meta = Some(Default::default());
    assert!(admit(ranked).is_err());
    let mut extra = page();
    extra.answers.push(extra.answers[0].clone());
    assert!(admit(extra).is_err());
}

#[test]
fn an_invalid_predecessor_cannot_restart_a_scan_at_the_first_cursor() {
    let next = Keyset(vec![Value::Binary(vec![1])]);
    let mut page = page();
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
        let mut page = page();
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
        let mut page = page();
        rows(&mut page).resume = Some(keyset(&cursor(key, i64::MIN)));
        assert_eq!(judge(&read, reply(Outcome::Page(page))).is_ok(), valid);
    }
}

#[test]
fn primary_rows_separates_lost_selections_from_retryable_routes() {
    let read = |reason| ReadError::from(wire::Refusal::from_reason(reason, wire::refusal::Effect::NotApplied as i32));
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
        (Reason::Gone(wire::refusal::Gone { current_scope: Some(Default::default()), ..Default::default() }), "unavailable"),
        (Reason::WriterEpochStale(Default::default()), "unavailable"),
        (Reason::Fenced(Default::default()), "unavailable"),
        (Reason::NotWriter(Default::default()), "unavailable"),
        (Reason::NotSeat(Default::default()), "unavailable"),
        (Reason::Redirect(Default::default()), "unavailable"),
        (Reason::SealUnavailable(Default::default()), "unavailable"),
        (Reason::Suspended(Default::default()), "unavailable"),
        (Reason::NotResident(Default::default()), "unavailable"),
        (Reason::Moved(Default::default()), "unavailable"),
        (Reason::SpanBusy(Default::default()), "overloaded"),
    ] {
        assert_eq!(read(reason), ReadError::Transient(name));
    }
    assert_eq!(read(Reason::Forbidden(Default::default())), ReadError::Unauthorized("forbidden"));
    assert_eq!(read(Reason::Unauthorized(Default::default())), ReadError::Unauthorized("unauthorized"));
    assert_eq!(read(Reason::Internal(Default::default())), ReadError::Transient("unavailable"));
    let exhausted = read(Reason::RowPageUnbounded(Default::default()));
    assert_eq!(exhausted, ReadError::Other);
    assert!(!exhausted.page_size_exceeded());
    assert!(matches!(ReadStatus::decode(&ReadStatus::encode_row_page_unbounded()), Ok(ReadStatus::Other { .. })));
}

#[test]
fn primary_rows_preserves_selection_and_route_diagnostics() {
    let refusal = |reason| ReadError::from(wire::Refusal::from_reason(reason, wire::refusal::Effect::NotApplied as i32));
    assert_eq!(refusal(Reason::UnknownTable(Default::default())), ReadError::SelectionUnavailable);
    assert_eq!(refusal(Reason::Undone(Default::default())), ReadError::SelectionUnavailable);
    assert_eq!(refusal(Reason::Redirect(Default::default())), ReadError::Transient("unavailable"));
    assert_eq!(refusal(Reason::Moved(Default::default())), ReadError::Transient("unavailable"));
}

#[test]
fn primary_rows_rejects_missing_or_inconsistent_evidence_after_the_envelope() {
    use wire::refusal::Effect;

    let mut refusal = wire::Refusal::from_reason(Reason::UnknownTable(Default::default()), Effect::NotApplied as i32);
    refusal.error.as_mut().unwrap().kind = rtdb_wire::error::v1::ErrorKind::Unavailable as i32;
    assert_eq!(ReadError::from(refusal.clone()), ReadError::Protocol("missing Data.Read refusal reason"));
    refusal.error = None;
    assert_eq!(ReadError::from(refusal.clone()), ReadError::Protocol("missing Data.Read refusal reason"));
    refusal.effect = Effect::MayHaveApplied as i32;
    assert_eq!(ReadError::from(refusal), ReadError::Protocol("invalid Data.Read refusal envelope"));
}

#[test]
fn only_an_admitted_refusal_can_reduce_the_page_size() {
    use wire::refusal::{Effect, LimitExceeded};

    let admit = |refusal| judge(&request(), reply(Outcome::Refusal(refusal))).unwrap_err();
    let valid = wire::Refusal::from_reason(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::PageBytes as i32, limit: Some(11), ..Default::default()
        }), Effect::NotApplied as i32);
    assert!(admit(valid.clone()).page_size_exceeded());
    for kind in [i32::MIN, 0, LimitKind::PageSize as i32, i32::MAX] {
        assert!(!(ReadError::LimitExceeded { kind, limit: Some(11) }).page_size_exceeded());
    }
    for malformed in [
        wire::Refusal { effect: 0, ..valid.clone() },
        wire::Refusal { effect: i32::MAX, ..valid.clone() },
        wire::Refusal { effect: Effect::MayHaveApplied as i32, ..valid.clone() },
        wire::Refusal { recorded_cut: Some(wire::Cut::default()), ..valid.clone() },
        wire::Refusal { work: vec![Default::default()], ..valid },
    ] {
        assert_eq!(admit(malformed), ReadError::Protocol("invalid Data.Read refusal envelope"));
    }
}

#[test]
fn erasure_and_byte_limits_survive_refusal_admission() {
    let refusal = |reason| judge(&request(), reply(Outcome::Refusal(wire::Refusal::from_reason(reason, wire::refusal::Effect::NotApplied as i32)))).unwrap_err();
    assert_eq!(refusal(Reason::ReadOvertaken(wire::Empty {})), ReadError::ErasedSinceBasis);
    assert_eq!(refusal(Reason::Erased(Default::default())), ReadError::ErasedSinceBasis);
    let busy = |code: &str| refusal(Reason::Busy(wire::Busy { code: code.into(), ..Default::default() }));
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
        let refusal = wire::Refusal::from_reason(Reason::Busy(wire::Busy { code: code.clone(), ..Default::default() }), wire::refusal::Effect::NotApplied as i32);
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
    assert_eq!(ReadStatus::decode(&[0]), Err(ReadError::Protocol("unread RTDB error detail")));
    let bytes = ReadStatus::encode_busy(ERASED_SINCE_BASIS, "basis changed");
    assert_eq!(ReadStatus::decode(&bytes), Ok(ReadStatus::ErasedSinceBasis { message: Some("basis changed".into()) }));
    let ordinary = ReadStatus::encode_busy("rtdb.error/busy", ERASED_SINCE_BASIS);
    assert!(matches!(ReadStatus::decode(&ordinary), Ok(ReadStatus::Other { .. })));
    let misleading = ReadStatus::encode_busy("rtdb.error/busy", "Row storage work exhausted");
    assert!(matches!(ReadStatus::decode(&misleading), Ok(ReadStatus::Other { .. })));
    let forwarded = ReadStatus::encode_row_page_unbounded();
    let detail = rtdb_wire::error_codec::decode_error_bytes(&forwarded).unwrap();
    assert!(matches!(
        detail.kind,
        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::RequestSize))
    ));
}

#[test]
fn the_summary_precedes_every_present_join_fusion_or_section_footprint() {
    let stated = |n: u8| Some(wire::ReadFootprint { partition_in: vec![Bytes::from(vec![n])], ..Default::default() });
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
            witness: Some(wire::QueryWitness { recipe: Bytes::from_static(b"recipe"), ..Default::default() }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    assert!(!answer.agrees_on_witness(true));
    assert!(answer.agrees_on_witness(false));
}

#[test]
fn flight_status_distinguishes_a_missing_selection_from_a_missing_object() {
    use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
    let status = |kind: rtdb_value::error::Code| {
        let detail = Anomaly::from_code(kind, "missing");
        ReadStatus::decode(&rtdb_wire::error_codec::encode_error_bytes(&detail))
    };
    let message = IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::MessageSize);
    assert_eq!(status(Kind::Incorrect(message).code()), Ok(ReadStatus::MessageSize));
    assert_eq!(status(public::TABLE.code()), Ok(ReadStatus::SelectionUnavailable));
    assert!(matches!(status(public::UNKNOWN_BASIS.code()), Ok(ReadStatus::Other { .. })));
    assert!(matches!(status(public::CUT_RETIRED.code()), Ok(ReadStatus::Other { .. })));
    // Through the coarse wire ErrorKind, NotFound loses its detail so MISSING_OBJECT projects to SelectionUnavailable.
    assert_eq!(status(public::MISSING_OBJECT.code()), Ok(ReadStatus::SelectionUnavailable));
}

#[test]
fn only_system_time_changes_what_a_page_requires() {
    assert_eq!(request_step::required_features(false), "typed.primary-rows");
    assert_eq!(request_step::required_features(true), "typed.primary-rows,typed.primary-rows-system-from");
}
