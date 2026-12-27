use bytes::Bytes;
use prost::Message;

use super::{
    ReadError, ReadStatus, TypedColumn, TypedCompareOp, TypedFilter, TypedKeyset, TypedPredicate,
    TypedPrimaryRows, TypedProjection, TypedReadPage, TypedReadRequest, TypedTable, TypedValidSelect, TypedValue,
    data::v1::{self as wire, answer::{Answer, Rows}, edep_evidence::Observation::{self, Base, NoneThrough},
        read_reply::Outcome, refusal::{LimitKind, Reason}},
};

fn request() -> TypedReadRequest {
    TypedReadRequest {
        database: "db".into(), database_id: [7; 16], at: 9,
        predicate: TypedPredicate {
            table: TypedTable { schema: "app".into(), name: "items".into() },
            places: vec![vec![3]],
            valid: TypedValidSelect::Overlaps { from_micros: 0, to_micros: None },
            filter: Some(TypedFilter::Compare {
                column: TypedColumn::Field("price".into()), op: TypedCompareOp::Eq, value: TypedValue::Int64(0),
            }),
        },
        primary_rows: TypedPrimaryRows {
            project: TypedProjection::Columns(vec!["price".into()]),
            limit: 1, include_system_from: true, after: None,
        },
        max_page_bytes: None,
    }
}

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
        cut: Some(wire::Cut { database_id: vec![7; 16].into(), position: Some(9), time_micros: None }),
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

fn reply(outcome: Outcome) -> Bytes {
    wire::ReadReply { database_id: vec![7; 16].into(), outcome: Some(outcome) }.encode_to_vec().into()
}

fn admit(page: wire::ReadPage) -> Result<TypedReadPage, ReadError> {
    request().admit_reply(reply(Outcome::Page(page)))
}

#[test]
fn primary_rows_require_the_selected_build_with_or_without_system_columns() {
    let revision = "b".repeat(40);
    let mut read = request();
    for system_from in [false, true] {
        read.primary_rows.include_system_from = system_from;
        assert!(read.primary_rows.requirements("").is_none());
        let names = read.primary_rows.requirements(&revision).unwrap();
        let mut names = names.split(',');
        assert_eq!(names.next(), Some("admission.served-revision"));
        let selected = rtdb_wire::requirement::Requirement::parse(names.next().unwrap()).unwrap();
        let rtdb_wire::requirement::Requirement::ServedRevision(served) = selected else { panic!() };
        assert!(served.accepts(&revision));
        assert!(!served.accepts(&"a".repeat(40)));
        assert_eq!(names.next(), Some("typed.primary-rows"));
        assert_eq!(names.next(), system_from.then_some("typed.primary-rows-system-from"));
        assert_eq!(names.next(), None);
    }
}

#[test]
fn scalar_identity_agrees_with_the_encoded_oneof_and_preserves_every_double_bit() {
    use TypedValue::*;
    let values = [
        Null, Bool(false), Bool(true), Int64(0), TimestampMicros(0), Utf8("x".into()),
        Binary(vec![b'x']), Id(vec![b'x']), Binary(vec![b'x', 0]), Id(vec![b'x', 0]),
        Float64(0.0), Float64(-0.0), Float64(f64::from_bits(0x7ff8_0000_0000_0001)),
        Float64(f64::from_bits(0x7ff8_0000_0000_0002)),
    ];
    for (i, left) in values.iter().enumerate() {
        let encoded = wire::TypedValue::from(left).encode_to_vec();
        if let Float64(expected) = left {
            let decoded = wire::TypedValue::decode(encoded.as_slice()).unwrap();
            let Some(wire::typed_value::Value::Float64(actual)) = decoded.value else { panic!() };
            assert_eq!(actual.to_bits(), expected.to_bits());
        }
        for (j, right) in values.iter().enumerate() {
            assert_eq!(left == right, i == j);
            assert_eq!(left == right, encoded == wire::TypedValue::from(right).encode_to_vec());
        }
    }
}

#[test]
fn explicit_zeroes_survive_the_generated_request_and_system_from_requires_the_selected_build() {
    let mut read = request();
    read.at = 0;
    let revision = "a".repeat(40);
    let names = read.primary_rows.requirements(&revision).unwrap();
    assert_eq!(names, format!("admission.served-revision,admission.served-revision={revision},typed.primary-rows,typed.primary-rows-system-from"));
    assert!(read.primary_rows.requirements(&"A".repeat(40)).is_none());
    assert!(read.primary_rows.requirements(&format!("{revision}|{revision}")).is_none());
    let message = wire::ReadRequest::decode(read.encode_to_vec().as_slice()).unwrap();
    assert_eq!(message.selector, Some(wire::read_request::Selector::At(0)));
    let query = &message.queries[0];
    assert!(matches!(query.shape.as_ref(), Some(wire::query::Shape::PrimaryRows(rows)) if rows.include_system_from));
    let predicate = query.predicate.as_ref().unwrap();
    assert_eq!(predicate.valid.as_ref().unwrap().encode_to_vec(), [26, 2, 8, 0]);
    let Some(wire::filter::Filter::Compare(compare)) = &predicate.filter.as_ref().unwrap().filter else { panic!() };
    assert_eq!(compare.op, Some(0));
    assert_eq!(compare.value.as_ref().unwrap().value, Some(wire::typed_value::Value::Int64(0)));
}

#[test]
fn a_present_footprint_must_repeat_the_exact_observation_even_for_absence() {
    assert_eq!(admit(page(Base(0))).unwrap().edep_evidence, Some(0));
    assert_eq!(admit(page(Base(u64::MAX))).unwrap().edep_evidence, Some(u64::MAX));
    assert_eq!(admit(page(NoneThrough(9))).unwrap().edep_evidence, None);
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
        read.admit_reply(reply.encode_to_vec().into())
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
    let mut read = request();
    read.at = 0;
    assert_eq!(read.admit_reply(reply(Outcome::Page(genesis.clone()))),
        Err(ReadError::Protocol("genesis cannot have a commit time")));
    genesis.cut.as_mut().unwrap().time_micros = None;
    assert_eq!(read.admit_reply(reply(Outcome::Page(genesis))).unwrap().cut.position, 0);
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
    let after = TypedKeyset { values: vec![TypedValue::Binary(vec![1, 0])] };
    rows(&mut valid).resume = Some((&after).into());
    let payload = admit(valid).unwrap().answer;
    assert_eq!(payload.arrow_ipc, Bytes::from_static(b"ipc"));
    assert_eq!(payload.resume, Some(after));
}

#[test]
fn an_ordinary_resume_cannot_hide_a_ranked_cursor_or_an_unwitnessed_footprint() {
    let next = TypedKeyset { values: vec![TypedValue::Binary(vec![1])] };
    let mut ranked = page(NoneThrough(9));
    rows(&mut ranked).resume = Some((&next).into());
    rows(&mut ranked).ranked_resume = Some(Default::default());
    assert_eq!(admit(ranked.clone()), Err(ReadError::Protocol("invalid PrimaryRows answer")));
    rows(&mut ranked).footprint.as_mut().unwrap().dependency =
        Some(wire::read_footprint::Dependency::Unwitnessed(wire::Empty {}));
    assert_eq!(admit(ranked.clone()), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
    rows(&mut ranked).ranked_resume = None;
    assert_eq!(admit(ranked), Err(ReadError::Protocol("PrimaryRows returned an unwitnessed footprint")));
}

#[test]
fn another_cut_unread_fields_and_incomplete_or_ranked_answers_are_refused() {
    for database_id in [vec![7; 15], vec![7; 17], vec![8; 16]] {
        let reply = wire::ReadReply { database_id: database_id.into(), outcome: None };
        assert_eq!(request().admit_reply(reply.encode_to_vec().into()), Err(ReadError::SelectionUnavailable));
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
    let mut bytes = reply(Outcome::Page(page(Base(3)))).to_vec();
    bytes.extend([0x18, 0]);
    assert!(request().admit_reply(bytes.into()).is_err());
}

#[test]
fn reissuing_a_resume_preserves_the_exact_keyset_and_rejects_payload_aliases() {
    use wire::typed_value::Value;
    let key = Bytes::from_static(&[0, 255, 0, 7]);
    let field = |value| wire::TypedValue { value: Some(value) };
    for time in [None, Some(i64::MIN), Some(0), Some(i64::MAX)] {
        let mut values = vec![field(Value::Binary(key.clone()))];
        values.extend(time.map(|start| field(Value::TimestampMicros(start))));
        let stated = wire::Keyset { values };
        let mut page = page(Base(3));
        rows(&mut page).resume = Some(stated.clone());
        let mut read = request();
        read.primary_rows.after = admit(page).unwrap().answer.resume;
        let encoded = wire::ReadRequest::decode(read.encode_to_vec().as_slice()).unwrap();
        let Some(wire::query::Shape::PrimaryRows(rows)) = &encoded.queries[0].shape else { panic!() };
        assert_eq!(rows.after, Some(stated));
    }
    for values in [
        vec![wire::TypedValue { value: None }],
        vec![field(Value::Binary(key.clone())), wire::TypedValue { value: None }],
        vec![field(Value::Id(key.clone()))],
        vec![field(Value::Binary(key)), field(Value::Int64(0))],
    ] {
        let mut page = page(Base(3));
        rows(&mut page).resume = Some(wire::Keyset { values });
        assert_eq!(admit(page), Err(ReadError::Protocol("invalid PrimaryRows resume value")));
    }
}

#[test]
fn an_invalid_predecessor_cannot_restart_a_scan_at_the_first_cursor() {
    let next = TypedKeyset { values: vec![TypedValue::Binary(vec![1])] };
    let mut page = page(Base(3));
    rows(&mut page).resume = Some((&next).into());
    let bytes = reply(Outcome::Page(page));
    let mut read = request();
    assert_eq!(read.admit_reply(bytes.clone()).unwrap().answer.resume, Some(next.clone()));
    for values in [vec![], vec![TypedValue::Binary(vec![])], vec![TypedValue::Id(vec![0])]] {
        read.primary_rows.after = Some(TypedKeyset { values });
        assert_eq!(read.admit_reply(bytes.clone()), Err(ReadError::Protocol("malformed PrimaryRows resume keyset")));
    }
    read.primary_rows.after = Some(next);
    assert_eq!(read.admit_reply(bytes), Err(ReadError::Protocol("PrimaryRows resume cursor did not advance")));
}

#[test]
fn an_empty_window_can_advance_by_time_but_cannot_repeat_or_change_key_shape() {
    let cursor = |start: Option<i64>| {
        let mut values = vec![TypedValue::Binary(vec![1])];
        values.extend(start.map(TypedValue::TimestampMicros));
        TypedKeyset { values }
    };
    let mut read = request();
    read.primary_rows.after = Some(cursor(Some(0)));
    for (time, valid) in [(Some(1), true), (Some(0), false), (Some(-1), false), (None, false)] {
        let mut page = page(Base(3));
        rows(&mut page).resume = Some((&cursor(time)).into());
        assert_eq!(read.admit_reply(reply(Outcome::Page(page))).is_ok(), valid);
    }
}

#[test]
fn a_zero_byte_extends_a_cursor_even_when_valid_time_goes_backwards() {
    let cursor = |key, start| TypedKeyset {
        values: vec![TypedValue::Binary(key), TypedValue::TimestampMicros(start)],
    };
    let mut read = request();
    read.primary_rows.after = Some(cursor(vec![1], i64::MAX));
    for (key, valid) in [(vec![1, 0], true), (vec![0, 255], false), (vec![1], false)] {
        let mut page = page(Base(3));
        rows(&mut page).resume = Some((&cursor(key, i64::MIN)).into());
        assert_eq!(read.admit_reply(reply(Outcome::Page(page))).is_ok(), valid);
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
    use wire::refusal::{Effect, LimitExceeded, RegistryOwnerEvidence};

    let admit = |refusal| request().admit_reply(reply(Outcome::Refusal(refusal))).unwrap_err();
    let valid = wire::Refusal {
        reason: Some(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::PageBytes as i32, limit: Some(11), ..Default::default()
        })),
        effect: Effect::NotApplied as i32,
        registry_owners: vec![RegistryOwnerEvidence { owner: Some(0), ..Default::default() }],
        ..Default::default()
    };
    assert!(admit(valid.clone()).page_size_exceeded());
    let mut second_placed = valid.clone();
    second_placed.registry_owners.push(RegistryOwnerEvidence {
        owner: Some(1), edep_evidence: evidence(Base(0)),
    });
    let rejected = admit(second_placed);
    assert_eq!(rejected, ReadError::Protocol("invalid custody evidence on a refusal"));
    assert!(!rejected.page_size_exceeded());
    for edep_evidence in [evidence(Base(0)), evidence(NoneThrough(0)), evidence(Base(u64::MAX))] {
        assert!(admit(wire::Refusal { edep_evidence, ..valid.clone() }).page_size_exceeded());
    }
    for kind in [i32::MIN, 0, LimitKind::PageSize as i32, i32::MAX] {
        assert!(!(ReadError::LimitExceeded { kind, limit: Some(11) }).page_size_exceeded());
    }
    for malformed in [
        wire::Refusal { edep_evidence: Some(wire::EdepEvidence::default()), ..valid.clone() },
        wire::Refusal { registry_owners: vec![RegistryOwnerEvidence::default()], ..valid.clone() },
        wire::Refusal {
            registry_owners: vec![RegistryOwnerEvidence { owner: Some(0), edep_evidence: evidence(Base(0)) }],
            ..valid.clone()
        },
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
    let refusal = |reason| request().admit_reply(reply(Outcome::Refusal(wire::Refusal {
        reason: Some(reason), effect: wire::refusal::Effect::NotApplied as i32, ..Default::default()
    }))).unwrap_err();
    assert_eq!(refusal(Reason::ReadOvertaken(wire::Empty {})), ReadError::ErasedSinceBasis);
    let busy = |code: &str| refusal(Reason::Busy(wire::refusal::Busy { code: code.into(), ..Default::default() }));
    let erased = super::ANOMALY_ERASED_SINCE_BASIS;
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
    let erased = super::ANOMALY_ERASED_SINCE_BASIS;
    for code in [format!("{erased}é"), format!("x{erased}"), erased.to_uppercase()] {
        let refusal = wire::Refusal {
            reason: Some(Reason::Busy(wire::refusal::Busy { code: code.clone(), ..Default::default() })),
            effect: wire::refusal::Effect::NotApplied as i32,
            ..Default::default()
        };
        let direct = request().admit_reply(reply(Outcome::Refusal(refusal)));
        assert_eq!(direct, Err(ReadError::Busy(code.clone())));
        let status = ReadStatus::encode_busy(&code, erased);
        assert_eq!(ReadStatus::decode(&status), Ok(ReadStatus::Other {
            message: Some(erased.to_owned()), busy_code: Some(code),
        }));
    }
}

#[test]
fn flight_status_preserves_a_proxied_refusal_without_inferring_it_from_the_message() {
    let bytes = ReadStatus::encode_busy(super::ANOMALY_ERASED_SINCE_BASIS, "basis changed");
    assert_eq!(ReadStatus::decode(&bytes), Ok(ReadStatus::ErasedSinceBasis { message: Some("basis changed".into()) }));
    let ordinary = ReadStatus::encode_busy("rtdb.error/busy", super::ANOMALY_ERASED_SINCE_BASIS);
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
