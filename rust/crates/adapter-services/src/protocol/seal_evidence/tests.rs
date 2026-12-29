use rtdb_adapter_api::evidence::{reply::{CommitEvidence, ReplyVerifier}, request::DecisionRequest};
use rtdb_cell::test_support::{cell_logs::CellLogs, keepers::CellKeepers};
use rtdb_domain::{placement::Scope, retry_identity::RetryIdentity};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_storage_encoding::coord::{Cut, LogCut, LogId};
use rtdb_submit::submit::{self as tx, decision};
use rtdb_value::timestamp::Timestamp;

use super::test_log::{PacketWriter, ROOT, covering, keepers, restored, shown, terms};
use super::*;

const DATABASE: DatabaseId = DatabaseId([7; 16]);

/// The log of [`DATABASE`] through the position `through`, in one packet after its birth.
async fn committed(through: u64) -> CommittedPacket {
    let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
    log.commit_group(through, None).await
}

#[tokio::test]
async fn a_frame_opens_at_its_own_place_and_version_and_in_no_other_database() {
    let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::aligned(100)).await;
    let packet = log.commit_group(4, None).await;
    for (at, version) in [(2, 102), (3, 103), (4, 104)] {
        assert_eq!(frame_of_version(&packet, Version(version)), Some(Lsn(at)));
        let (sealed, frame) = shown(&packet, at);
        let opened = |database: &[u8], version| exact_version_frame(database, Version(version), &sealed, &frame, &AlignedFacts);
        assert_eq!(opened(&DATABASE.0, version).unwrap().at(), Lsn(at));
        assert!(opened(&DATABASE.0, at).is_err(), "a log position is no version");
        assert!(opened(&DATABASE.0, version + 1).is_err());
        assert!(opened(&[8; 16], version).is_err());
    }
    assert_eq!(frame_of_version(&packet, Version(4)), None);
    assert!(exact_frame(&packet, Lsn(5)).is_err());
}

#[tokio::test]
async fn a_signed_cut_opens_the_last_frame_of_the_tip() {
    let tip = committed(4).await;
    let proto::SignedCut { proof, frame } = signed_cut(&tip).unwrap();
    let sealed = proto::SealEvidence { proof, kind: proto::SealKind::Exact.into() };
    assert_eq!(verify_frame(&sealed, &frame.unwrap()).unwrap().at(), tip.last());
}

#[tokio::test]
async fn an_exact_seal_names_the_end_of_its_batch_without_a_frame() {
    let packet = committed(4).await;
    let (sealed, _) = shown(&packet, 2);
    assert_eq!(batch_end(&DATABASE, &sealed), Ok(Lsn(4)));
    assert_eq!(batch_end(&DATABASE, &covering(&sealed)), Err(Invalid::Malformed.anomaly()));
    assert!(batch_end(&DatabaseId([8; 16]), &sealed).is_err());
    let (other, _) = shown(&committed(4).await, 2);
    let ([segment, genesis, _], [_, _, seal]) = (sealed.batch_fields().unwrap(), other.batch_fields().unwrap());
    let forged = proto::SealEvidence { proof: Some(proto::CommitProof::batch(segment, genesis, seal)), ..sealed.clone() };
    assert!(batch_end(&DATABASE, &forged).is_err(), "a seal that the writer of the segment did not sign");
}

#[tokio::test]
async fn birth_evidence_opens_the_birth_that_the_log_begins_with() {
    let (mut log, birth) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
    let evidence = birth_evidence(&birth).unwrap();
    assert!(matches!(evidence.birth, Some(proto::birth_evidence::Birth::Created(_))));
    let (opened, frame) = verify_birth(&evidence).unwrap();
    assert_eq!((opened, frame.at()), (Birth::Created { database: DATABASE, writer_epoch: log.epoch, terms: terms() }, BIRTH));
    assert!(fork_birth(&birth).is_err(), "a created database is no fork");
    assert!(birth_evidence(&log.commit(5).await).is_err(), "a packet without the birth");
}

/// The keepers of a cell. They certify the evidence of every log here.
fn cell() -> CellKeepers { keepers(&CellLogs::scope()) }

/// `applied` without what shows its commit, as an earlier send's decision or as the reply's own.
fn unproved(applied: &proto::Applied, replayed: bool) -> proto::Applied { proto::Applied { commit: None, replayed, ..applied.clone() } }

/// The request of a submit under `retry`, without and with the demand for a keeper quorum.
fn submitted(retry: &RetryIdentity) -> [DecisionRequest; 2] {
    [false, true].map(|require_keeper_quorum| DecisionRequest::submit(&rtdb_adapter_api::v1::TransactRequest {
        retry_identity: Some(rtdb_adapter_api::typed::retry_key_to_wire(retry)), require_keeper_quorum, ..Default::default()
    }).unwrap())
}

#[tokio::test]
async fn an_applied_reply_is_refused_when_any_stated_part_differs_from_the_signed_outcome() {
    let retry = RetryIdentity::perpetual([5; 16]).unwrap();
    let [request, strict] = submitted(&retry);
    let (binding, principal) = (decision::Binding { salt: [4; 32], request: request.digest() }, [3; 32]);
    let cut = Cut::new(DATABASE.0, 2);
    let evidence = tx::Evidence::Applied {
        head: tx::Head { cut: LogCut { log: LogId::of(DATABASE), through: cut.version() }, time: Some(Timestamp(2)) },
        batch_digest: [9; 32],
        adds: vec![tx::AddResult { mutation_ordinal: 0, effective_delta: 5 }],
        erasures: vec![[6; 16]],
    };
    let signed = decision::commitment(
        &binding, &tx::receipt_key(&principal, &retry), &decision::Outcome::Applied { evidence: &evidence },
    ).unwrap();
    let receipt = tx::AdapterReceipt {
        basis: cut, system_time: Timestamp(2), adapter: Some(evidence),
        reservation_guard: None, decision: Some(binding), replayed: false,
    };
    let Ok(crate::protocol::SubmitResult::Applied(stated)) = crate::protocol::receipt_submit(DATABASE, &receipt)
        else { panic!("an applied receipt") };
    let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
    let shows = |packet: &CommittedPacket| {
        let ExactFrame { sealed, frame, commit } = exact_frame(packet, Lsn(2)).unwrap();
        proto::Applied { sealed: Some(sealed), frame: Some(frame), commit: Some(commit), ..stated.clone() }
    };
    let honest = shows(&log.commit_group(3, Some(signed)).await);

    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let check = |applied: &proto::Applied| verifier.applied(applied, &principal, &request);
    let quorum = check(&honest).unwrap();
    assert_eq!(quorum.evidence(), CommitEvidence::KeeperQuorum);
    assert_eq!(quorum.keeper_quorum().unwrap().version, 2);
    assert_eq!(check(&honest).unwrap().committed().unwrap().version, 2);
    assert_eq!(verifier.applied(&honest, &principal, &strict).unwrap().evidence(), CommitEvidence::KeeperQuorum);

    assert!(check(&unproved(&honest, false)).is_err(), "a signature alone cannot establish an original");
    let replay = unproved(&honest, true);
    let signed_only = check(&replay).unwrap();
    assert_eq!(signed_only.evidence(), CommitEvidence::SignedOnly);
    assert_eq!(signed_only.opening().version, 2);
    assert!(signed_only.committed().is_err());
    assert!(check(&replay).unwrap().keeper_quorum().is_err());
    assert!(verifier.applied(&replay, &principal, &strict).is_err());
    let proved = proto::Applied { commit: honest.commit.clone(), ..replay.clone() };
    assert_eq!(check(&proved).unwrap().keeper_quorum().unwrap().version, 2);
    let elsewhere = exact_frame(&committed(3).await, Lsn(2)).unwrap().commit;
    let contradictory = proto::Applied { commit: Some(elsewhere), ..replay };
    assert!(check(&contradictory).is_err(), "keeper votes of another batch are refused and not left out");

    let mut oversized = honest.clone();
    oversized.sealed.as_mut().unwrap().proof = Some(proto::CommitProof::batch(&[0; 16], &vec![0; MAX_GENESIS_BYTES + 1], &[]));
    assert!(check(&oversized).is_err(), "a genesis past the bound is not decoded");
    let detached = |request, key| DecisionRequest::detached(request, key, false);
    assert!(verifier.applied(&honest, &principal, &detached([8; 32], retry.clone())).is_err(), "another request under the same key");
    assert!(verifier.applied(&honest, &[2; 32], &request).is_err(), "another principal's decision");
    let other_key = RetryIdentity::perpetual([8; 16]).unwrap();
    assert!(verifier.applied(&honest, &principal, &detached(binding.request, other_key)).is_err(), "another retry key");
    assert!(ReplyVerifier::new("other", DATABASE.0, cell.identities()).applied(&honest, &principal, &request).is_err());

    let late = |applied: Option<proto::Applied>, request| verifier.erased_late(
        &proto::ErasedLate { applied, acknowledge_by_micros: Some(5) }, &principal, request,
    );
    assert_eq!(late(Some(honest.clone()), &request).unwrap().keeper_quorum().unwrap().version, 2, "a late erase proves the same decision");
    assert!(late(Some(unproved(&honest, true)), &strict).is_err());
    assert!(late(None, &request).is_err());
    assert!(late(Some(proto::Applied { erasures: Vec::new(), ..honest.clone() }), &request).is_err());

    let edits: [(&str, fn(&mut proto::Applied)); 6] = [
        ("digest", |applied| applied.batch_digest = Bytes::from_static(&[8; 32])),
        ("add", |applied| applied.adds[0].effective_delta = 6),
        ("erasure", |applied| applied.erasures.clear()),
        ("time", |applied| applied.cut.as_mut().unwrap().time_micros = Some(3)),
        ("salt", |applied| applied.decision.as_mut().unwrap().salt = Bytes::from_static(&[5; 32])),
        ("opening", |applied| applied.decision = None),
    ];
    for (part, edit) in edits {
        let mut forged = honest.clone();
        edit(&mut forged);
        assert!(check(&forged).is_err(), "{part}");
    }
    assert!(check(&shows(&committed(3).await)).is_err(), "a frame that commits to no decision");
}

#[tokio::test]
async fn a_recorded_refusal_settles_only_the_request_it_answers() {
    use proto::{Reason, refusal::{self, outside_window::Side}};
    use rtdb_adapter_api::v1::{Receipt, receipt::Outcome};

    let retry = RetryIdentity::perpetual([5; 16]).unwrap();
    let [request, strict] = submitted(&retry);
    let (binding, principal) = (decision::Binding { salt: [4; 32], request: request.digest() }, [3; 32]);
    let signed = decision::commitment(
        &binding, &tx::receipt_key(&principal, &retry), &decision::Outcome::Refused(decision::RefusalClass::OutsideLate),
    ).unwrap();
    let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
    let ExactFrame { sealed, frame, commit } = exact_frame(&log.commit_group(3, Some(signed)).await, Lsn(2)).unwrap();
    let window = |side: Side| Reason::OutsideWindow(refusal::OutsideWindow { side: side.into() });
    let cut = proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(2), time_micros: Some(2) };
    let honest = Receipt {
        database_id: Bytes::copy_from_slice(&DATABASE.0),
        outcome: Some(Outcome::Refusal(proto::Refusal::recorded(cut.clone(), window(Side::Late)))),
        refusal_evidence: Some(proto::RecordedRefusalEvidence {
            sealed: Some(sealed), frame: Some(frame), commit: Some(commit), replayed: false,
            decision: Some(proto::DecisionEvidence { salt: Bytes::copy_from_slice(&binding.salt) }),
        }),
        ..Default::default()
    };
    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let check = |reply: &Receipt| verifier.refused(reply, &principal, &request);
    let (class, opened) = check(&honest).unwrap();
    assert_eq!((class, opened.evidence()), (decision::RefusalClass::OutsideLate, CommitEvidence::KeeperQuorum));
    assert_eq!(opened.committed().unwrap().version, 2);
    assert_eq!(verifier.refused(&honest, &principal, &strict).unwrap().1.keeper_quorum().unwrap().version, 2);

    let unproved = |replayed| {
        let mut reply = honest.clone();
        let evidence = reply.refusal_evidence.as_mut().unwrap();
        (evidence.commit, evidence.replayed) = (None, replayed);
        reply
    };
    assert!(check(&unproved(false)).is_err(), "a signature alone cannot establish an original");
    assert_eq!(check(&unproved(true)).unwrap().1.evidence(), CommitEvidence::SignedOnly);
    assert!(verifier.refused(&unproved(true), &principal, &strict).is_err());

    let detached = |request, key| DecisionRequest::detached(request, key, false);
    assert!(verifier.refused(&honest, &principal, &detached([8; 32], retry.clone())).is_err(), "another request under the same key");
    assert!(verifier.refused(&honest, &[2; 32], &request).is_err(), "another principal");
    assert!(verifier.refused(&honest, &principal, &detached(binding.request, RetryIdentity::perpetual([8; 16]).unwrap())).is_err());
    let told = |refusal| Receipt { outcome: Some(Outcome::Refusal(refusal)), ..honest.clone() };
    assert!(check(&told(proto::Refusal::recorded(cut.clone(), window(Side::Early)))).is_err(), "another class");
    let elsewhere = proto::Cut { position: Some(3), ..cut.clone() };
    assert!(check(&told(proto::Refusal::recorded(elsewhere, window(Side::Late)))).is_err(), "another cut");
    let unrecorded = proto::Refusal { recorded_cut: None, ..proto::Refusal::recorded(cut, window(Side::Late)) };
    assert!(check(&told(unrecorded)).is_err());
    assert!(check(&Receipt { refusal_evidence: None, ..honest.clone() }).is_err());
}

#[tokio::test]
async fn an_erased_answer_proves_some_decision_and_never_whose_or_which() {
    use rtdb_adapter_api::v1::{Receipt, receipt::Outcome};

    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let cut = |time_micros| proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(2), time_micros };
    let reply = |answer: proto::AnswerErased| Receipt {
        database_id: Bytes::copy_from_slice(&DATABASE.0), outcome: Some(Outcome::AnswerErased(answer)), ..Default::default()
    };
    let shows = |packet: &CommittedPacket| {
        let ExactFrame { sealed, frame, commit } = exact_frame(packet, Lsn(2)).unwrap();
        proto::AnswerErased { cut: Some(cut(Some(2))), sealed: Some(sealed), frame: Some(frame), commit: Some(commit) }
    };
    let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
    let proved = shows(&log.commit_group(3, Some([8; 32])).await);
    let answer = verifier.erased(&reply(proved.clone())).unwrap();
    let signed = answer.signed.unwrap();
    assert_eq!((answer.rtdb_says_decided_at, signed.at().version, signed.evidence()), (2, 2, CommitEvidence::KeeperQuorum));
    let unproved = verifier.erased(&reply(proto::AnswerErased { commit: None, ..proved.clone() })).unwrap().signed.unwrap();
    assert_eq!((unproved.at().version, unproved.evidence()), (2, CommitEvidence::SignedOnly));

    let bare = verifier.erased(&reply(proto::AnswerErased { cut: Some(cut(None)), ..Default::default() })).unwrap();
    assert_eq!(bare.rtdb_says_decided_at, 2);
    assert!(bare.signed.is_none(), "a position without a frame is RTDB's word alone");

    let refused = [
        ("a frame that commits to no decision", shows(&committed(3).await)),
        ("a frame at another position", proto::AnswerErased { cut: Some(proto::Cut { position: Some(3), ..cut(Some(3)) }), ..proved.clone() }),
        ("a time the frame does not sign", proto::AnswerErased { cut: Some(cut(Some(9))), ..proved.clone() }),
        ("a time without its frame", proto::AnswerErased { cut: Some(cut(Some(2))), ..Default::default() }),
        ("a frame without its seal", proto::AnswerErased { sealed: None, ..proved.clone() }),
        ("no position", proto::AnswerErased::default()),
    ];
    for (part, answer) in refused {
        assert!(verifier.erased(&reply(answer)).is_err(), "{part}");
    }
    assert!(ReplyVerifier::new("other", DATABASE.0, cell.identities()).erased(&reply(proved)).is_err());
    assert!(verifier.erased(&Receipt { database_id: Bytes::copy_from_slice(&DATABASE.0), ..Default::default() }).is_err());
}

#[tokio::test]
async fn an_answer_without_a_record_is_named_as_rtdbs_word_and_a_stripped_record_is_not() {
    use rtdb_adapter_api::v1::receipt::Outcome;
    use proto::{Reason, refusal::{Effect}};
    use rtdb_adapter_api::evidence::reply::UnrecordedAnswer;

    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let cut = proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(5), time_micros: Some(5) };
    let reply = |outcome| rtdb_adapter_api::v1::Receipt {
        database_id: Bytes::copy_from_slice(&DATABASE.0), outcome: Some(outcome), ..Default::default()
    };
    let refusal = |effect: Effect, appended_nothing| proto::Refusal {
        appended_nothing, ..proto::Refusal::from_reason(Reason::Unauthorized(Default::default()), effect as i32)
    };
    let applied = proto::Applied { cut: Some(cut.clone()), ..Default::default() };
    let validated = proto::Validated { cut: Some(cut.clone()) };
    for (outcome, expected) in [
        (Outcome::Refusal(proto::Refusal {
            ..proto::Refusal::from_reason(Reason::AssertFailed(Default::default()), Effect::NotApplied.into())
        }), UnrecordedAnswer::RtdbSaysNotApplied),
        (Outcome::Refusal(refusal(Effect::NotApplied, false)), UnrecordedAnswer::MayHaveApplied),
        (Outcome::Refusal(refusal(Effect::MayHaveApplied, true)), UnrecordedAnswer::RtdbSaysNothingAppended),
        (Outcome::Refusal(refusal(Effect::MayHaveApplied, false)), UnrecordedAnswer::MayHaveApplied),
        (Outcome::Validated(validated.clone()), UnrecordedAnswer::RtdbSaysValidatedAt { position: 5 }),
    ] {
        assert_eq!(verifier.unrecorded(&reply(outcome)).unwrap(), expected);
    }
    let elsewhere = proto::Cut { database_id: Bytes::from_static(&[8; 16]), ..cut.clone() };
    let late = applied.clone();
    for (part, outcome) in [
        ("a recorded refusal without its proof", Outcome::Refusal(proto::Refusal { recorded_cut: Some(cut.clone()), ..refusal(Effect::NotApplied, false) })),
        ("an unstated effect", Outcome::Refusal(refusal(Effect::Unspecified, false))),
        ("a definite refusal that also claims no append", Outcome::Refusal(refusal(Effect::NotApplied, true))),
        ("an applied batch without its proof", Outcome::Applied(proto::Applied { batch_digest: Bytes::from_static(&[1; 32]), ..applied.clone() })),
        ("an applied reply with its cut alone", Outcome::Applied(applied)),
        ("a validation in another database", Outcome::Validated(proto::Validated { cut: Some(elsewhere), ..validated })),
        ("a late erase", Outcome::ErasedLate(proto::ErasedLate { applied: Some(late), acknowledge_by_micros: Some(1) })),
        ("an erased answer", Outcome::AnswerErased(proto::AnswerErased { cut: Some(cut), ..Default::default() })),
    ] {
        assert!(verifier.unrecorded(&reply(outcome)).is_err(), "{part}");
    }
}

#[tokio::test]
async fn the_record_of_a_page_stands_at_its_cut_under_a_certified_writer() {
    use proto::read_cut_evidence::{Anchor, Record};
    use rtdb_adapter_api::evidence::certificate::PageRecord;

    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let cut = |position, time_micros| proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(position), time_micros };
    let page = |cut, evidence| proto::ReadPage { cut: Some(cut), evidence: Some(evidence), ..Default::default() };

    let packet = committed(3).await;
    let evidence = crate::protocol::pages::frame_cut_evidence(&packet, Lsn(2)).unwrap();
    let digest = opening_at(&packet, Lsn(2)).unwrap().header.digest();
    let shown = verifier.page_record(&page(cut(2, Some(2)), evidence.clone())).unwrap();
    assert_eq!(shown, PageRecord::Frame { digest, signs_time: true });
    for (part, cut) in [
        ("another position", cut(3, Some(2))), ("another time", cut(2, Some(3))), ("no time", cut(2, None)),
        ("another database", proto::Cut { database_id: Bytes::from_static(&[9; 16]), ..cut(2, Some(2)) }),
    ] {
        assert!(verifier.page_record(&page(cut, evidence.clone())).is_err(), "{part}");
    }
    let renamed = proto::ReadCutEvidence { anchor: Some(Anchor::Record(Record { frame_digest: vec![1; 32].into() })), ..evidence.clone() };
    assert!(verifier.page_record(&page(cut(2, Some(2)), renamed)).is_err(), "a digest of another record");
    let other = ReplyVerifier::new("other", DATABASE.0, cell.identities());
    assert!(other.page_record(&page(cut(2, Some(2)), evidence)).is_err(), "another cell");

    let empty = proto::ReadCutEvidence { anchor: Some(Anchor::Genesis(proto::Empty {})), ..Default::default() };
    assert_eq!(verifier.page_record(&page(cut(0, None), empty.clone())).unwrap(), PageRecord::Empty);
    assert!(verifier.page_record(&page(cut(1, Some(1)), empty)).is_err(), "only the empty cut has no record");
    assert!(verifier.page_record(&proto::ReadPage { cut: Some(cut(0, None)), ..Default::default() }).is_err(), "a page without evidence");
}

/// A tip whose batch ends at position 9, by a writer that knew the commit of 4 when it signed it.
async fn tip(line: FrameCoordinates) -> CommittedPacket {
    let (mut log, _) = PacketWriter::created(DATABASE, line).await;
    log.commit_group(4, None).await;
    log.commit_group(9, None).await
}

fn signed_at(position: u64) -> proto::Cut {
    proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(position), time_micros: Some(1) }
}

#[tokio::test]
async fn a_signed_cut_names_its_database_and_writer_and_reaches_only_a_committed_cut() {
    use rtdb_adapter_api::evidence::cut::CutStanding;

    let signed = signed_cut(&tip(FrameCoordinates::default()).await).unwrap();
    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());

    let shown = verifier.signed_cut(&signed, &signed_at(4)).unwrap();
    assert_eq!((shown.standing, shown.committed), (CutStanding::Committed, Some(4)));
    assert!(verifier.signed_cut(&signed, &signed_at(5)).is_err(), "a signed batch is not yet a committed one");
    assert!(verifier.signed_cut(&signed, &proto::Cut { database_id: Bytes::from_static(&[9; 16]), ..signed_at(4) }).is_err());
    assert!(ReplyVerifier::new("other", DATABASE.0, cell.identities()).signed_cut(&signed, &signed_at(4)).is_err(), "another cell");
    assert!(ReplyVerifier::new("cell", [9; 16], cell.identities()).signed_cut(&signed, &signed_at(4)).is_err(), "another database");

    let missing = proto::SignedCut { proof: None, ..signed.clone() };
    assert!(verifier.signed_cut(&missing, &signed_at(4)).is_err());
    let mut unknown = signed.clone();
    unknown.proof.as_mut().unwrap().kind = u32::MAX;
    assert!(verifier.signed_cut(&unknown, &signed_at(4)).is_err());
    let other = signed_cut(&tip(FrameCoordinates::default()).await).unwrap();
    let ([segment, genesis, _], [_, _, seal]) =
        (signed.proof.as_ref().unwrap().batch_fields().unwrap(), other.proof.as_ref().unwrap().batch_fields().unwrap());
    let sealed = |seal| proto::SignedCut { proof: Some(proto::CommitProof::batch(segment, genesis, seal)), frame: None };
    assert!(verifier.signed_cut(&sealed(seal), &signed_at(4)).is_err(), "another segment's writer");
    let opened = sealed(&[]);
    let shown = verifier.signed_cut(&opened, &signed_at(0)).unwrap();
    assert_eq!((shown.standing, shown.committed), (CutStanding::Opened, None));
    assert!(shown.committed().is_err(), "an opened segment shows no commit");
    assert!(verifier.signed_cut(&opened, &signed_at(1)).is_err());
}

#[tokio::test]
async fn a_signed_cut_of_an_imported_database_reaches_the_versions_its_frame_states() {
    let cell = cell();
    let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
    let (near, far) = (tip(FrameCoordinates::aligned(100)).await, tip(FrameCoordinates::aligned(200)).await);
    let signed = |tip: &CommittedPacket, at| {
        let (sealed, frame) = shown(tip, at);
        proto::SignedCut { proof: sealed.proof, frame: Some(frame) }
    };
    // Every frame of the batch states the same distance, so any of them opens the versions of its end and of its commit.
    for at in [5, 9] {
        assert_eq!(verifier.signed_cut(&signed(&near, at), &signed_at(104)).unwrap().committed, Some(104));
        assert!(verifier.signed_cut(&signed(&near, at), &signed_at(105)).is_err());
    }
    let bare = proto::SignedCut { frame: None, ..signed(&near, 9) };
    assert!(verifier.signed_cut(&bare, &signed_at(5)).is_err(), "positions alone reach no version above them");
    assert!(verifier.signed_cut(&bare, &signed_at(4)).is_ok());

    let foreign = proto::SignedCut { frame: signed(&far, 9).frame, ..signed(&near, 9) };
    assert!(verifier.signed_cut(&foreign, &signed_at(4)).is_err(), "a frame that the sealed batch does not hold");
    let unsealed = proto::SignedCut { proof: None, ..signed(&near, 9) };
    assert!(verifier.signed_cut(&unsealed, &signed_at(0)).is_err(), "a frame needs the seal of its batch");
}

fn restore(marker: u64, cap: u64, previous: Option<u64>, restore_time_micros: i64) -> RestoredControlFields {
    RestoredControlFields {
        marker_position: Lsn(marker),
        marker_version: Version(marker),
        cap_position: Version(cap),
        cap_time_micros: Some(cap as i64),
        previous_marker: previous.map(Version),
        restore_time_micros: Some(restore_time_micros),
    }
}

async fn entry(fields: RestoredControlFields) -> proto::SealedRestore {
    restored(DATABASE, fields, [fields.marker_position.0 as u8; 32]).await
}

fn chain_page(entries: Vec<proto::SealedRestore>, end: proto::restore_chain_page::End) -> proto::RestoreChainPage {
    proto::RestoreChainPage { entries, end: Some(end) }
}

fn born() -> proto::restore_chain_page::End { proto::restore_chain_page::End::Birth(proto::Empty {}) }

/// The end of a chain at the floor `at`, which the frame of that version proves.
async fn floor(at: u64) -> proto::restore_chain_page::End {
    let (sealed, frame) = shown(&committed(at).await, at);
    proto::restore_chain_page::End::Floor(proto::RestorableFloor {
        cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(at), time_micros: Some(at as i64) }),
        evidence: Some(proto::restorable_floor::Evidence::Exact(sealed)),
        exact_frame: Some(frame),
    })
}

type Read = Result<(Vec<RestoredControlFields>, VerifiedChainEnd)>;

fn read(start: RestoreChainStart<'_>, page: &proto::RestoreChainPage) -> Read {
    verify_restore_chain_page(&DATABASE.0, start, page, &AlignedFacts)
}

#[tokio::test]
async fn restore_chain_refuses_entry_after_birth_terminated_link() {
    use proto::restore_chain_page::End;

    let (first, second) = (restore(5, 2, None, 502), restore(9, 6, None, 506));
    let first_entry = entry(first).await;
    let head = || RestoreChainStart::FromHead(Some(&first));

    let past_birth = chain_page(vec![first_entry.clone(), entry(second).await], born());
    assert_eq!(read(head(), &past_birth), Err(discontinuous()));
    assert_eq!(read(RestoreChainStart::FromMarker(5), &past_birth), Err(discontinuous()));
    assert_eq!(verify_restore_chain_reply(&DATABASE.0, None, &past_birth, &AlignedFacts), Err(discontinuous()));

    let ends = |end| chain_page(vec![first_entry.clone()], end);
    assert_eq!(read(head(), &ends(born())), Ok((vec![first], VerifiedChainEnd::Birth)));
    assert_eq!(read(head(), &ends(floor(10).await)), Err(discontinuous()));
    assert_eq!(read(head(), &ends(End::NextMarker(1))), Err(discontinuous()));
}

#[tokio::test]
async fn reverse_pages_remember_nonadjacent_caps_and_commit_order() {
    use proto::restore_chain_page::End;

    async fn start(cap: u64) -> RestoreContinuation {
        let (last, before) = (restore(12, cap, Some(10), 12), restore(10, 8, Some(7), 10));
        let page = chain_page(vec![entry(last).await, entry(before).await], End::NextMarker(7));
        let (_, end) = read(RestoreChainStart::FromHead(Some(&last)), &page).unwrap();
        let VerifiedChainEnd::More(next) = end else { panic!("missing continuation") };
        assert_eq!(next.marker(), 7);
        next
    }
    async fn older(time: i64) -> proto::RestoreChainPage { chain_page(vec![entry(restore(7, 3, None, time)).await], born()) }
    let resume = |next: &RestoreContinuation, page: &proto::RestoreChainPage| read(RestoreChainStart::Continue(next.clone()), page);

    // Both adjacent pairs pass. The oldest interval hides 5 from the first page.
    let tail = older(7).await;
    assert!(read(RestoreChainStart::FromMarker(7), &tail).is_ok());
    assert_eq!(resume(&start(5).await, &tail), Err(discontinuous()));
    let next = start(3).await;
    assert_eq!(resume(&next, &tail), Ok((vec![restore(7, 3, None, 7)], VerifiedChainEnd::Birth)));
    assert_eq!(resume(&next, &older(10).await), Err(discontinuous()));
    assert_eq!(
        verify_restore_chain_page(&[8; 16], RestoreChainStart::Continue(next.clone()), &tail, &AlignedFacts),
        Err(discontinuous()),
    );
    assert_eq!(
        verify_restore_chain_page(&DATABASE.0[..15], RestoreChainStart::FromHead(None), &chain_page(Vec::new(), born()), &AlignedFacts),
        Err(malformed()),
    );
    assert_eq!(resume(&next, &chain_page(Vec::new(), floor(7).await)), Err(discontinuous()));
    assert_eq!(resume(&next, &chain_page(Vec::new(), floor(8).await)), Ok((Vec::new(), VerifiedChainEnd::Floor(8))));
    assert_eq!(resume(&next, &chain_page(Vec::new(), End::NextMarker(7))), Err(discontinuous()), "a page that does not advance");
}

#[tokio::test]
async fn restore_chain_from_head_refuses_first_entry_differing_from_last_restore() {
    let (first, last) = (restore(4, 2, None, 502), restore(7, 1, Some(4), 505));
    let first_entry = entry(first).await;
    let head = || RestoreChainStart::FromHead(Some(&last));

    let whole = chain_page(vec![entry(last).await, first_entry.clone()], born());
    assert_eq!(read(head(), &whole), Ok((vec![last, first], VerifiedChainEnd::Birth)));

    let older = chain_page(vec![first_entry], born());
    assert_eq!(read(head(), &older), Err(discontinuous()));
    assert_eq!(read(RestoreChainStart::FromHead(None), &older), Err(discontinuous()));

    let empty = chain_page(Vec::new(), born());
    assert_eq!(read(head(), &empty), Err(discontinuous()));
    assert_eq!(read(RestoreChainStart::FromHead(None), &empty), Ok((Vec::new(), VerifiedChainEnd::Birth)));

    let above = chain_page(Vec::new(), floor(8).await);
    assert_eq!(read(head(), &above), Ok((Vec::new(), VerifiedChainEnd::Floor(8))));
    assert_eq!(read(head(), &chain_page(Vec::new(), floor(7).await)), Err(discontinuous()));
    assert_eq!(read(RestoreChainStart::FromMarker(0), &above), Err(discontinuous()));
}

#[tokio::test]
async fn a_lineage_shows_no_restore_without_the_ones_between() {
    use rtdb_adapter_api::evidence::lineage::LineageEvidence;

    async fn born_in(cell: &str) -> Option<proto::BirthEvidence> {
        let scope = Scope { cell: cell.to_owned().try_into().unwrap(), ..CellLogs::scope() };
        let mut log = PacketWriter::first_in(&scope, DATABASE, FrameCoordinates::default()).await;
        let birth = Birth::Created { database: DATABASE, writer_epoch: log.epoch, terms: terms() };
        Some(birth_evidence(&log.birth(birth).await).unwrap())
    }
    let (newest, middle, oldest) =
        (restore(12, 11, Some(10), 12), restore(10, 9, Some(7), 10), restore(7, 3, None, 7));
    let [third, second, first] = [entry(newest).await, entry(middle).await, entry(oldest).await];
    let whole = [third.clone(), second.clone(), first.clone()];
    let birth = born_in("cell").await;
    let cell = cell();
    let read = |birth: &Option<proto::BirthEvidence>, restores: &[proto::SealedRestore], floor| {
        let kept = LineageEvidence { birth: birth.clone(), restores: restores.to_vec(), floor };
        ReplyVerifier::new("cell", DATABASE.0, cell.identities()).lineage(&kept)
    };

    let lineage = read(&birth, &whole, None).unwrap();
    assert_eq!(lineage.restores, [newest, middle, oldest]);
    assert_eq!((lineage.birth.created().unwrap().0, lineage.born_at), (DATABASE, Version(1)));
    assert!(read(&birth, &[], None).unwrap().restores.is_empty());
    assert_eq!(read(&birth, &whole[..2], Some(8)).unwrap().restores, [newest, middle]);

    assert!(read(&birth, &[third, first.clone()], None).is_err(), "a restore is left out");
    assert!(read(&birth, &whole[..2], None).is_err(), "the oldest restore is left out without a floor");
    assert!(read(&birth, &whole[..2], Some(6)).is_err(), "the floor retains the restore that is left out");
    assert!(read(&birth, &whole, Some(8)).is_err(), "nothing lies before the first restore");
    let (packet, opening) = PacketWriter::first(DATABASE, FrameCoordinates::default()).await
        .restore(restore(1, 0, None, 1), [1; 32], b"restore").await;
    let unborn = sealed_restore(&Bytes::copy_from_slice(&DATABASE.0), &packet, &opening).unwrap();
    assert!(read(&birth, &[unborn], None).is_err(), "no restore precedes the birth");
    assert!(read(&None, &whole, None).is_err());
    assert!(read(&born_in("other").await, &whole, None).is_err(), "another cell gave birth to it");
    let edited = proto::SealedRestore { opening: entry(restore(7, 4, None, 7)).await.opening, ..first };
    assert!(read(&birth, &[edited], None).is_err(), "the writer signed another cap");
}

mod birth_cut {
    use rtdb_adapter_api::evidence::certificate::{
        ClientState, verify_birth_cut, verify_change_page, verify_inherited_cut, verify_read_page,
    };
    use rtdb_frame_evidence::certificate::{ReadKind, Selection, Verdict};
    use rtdb_history::lineage::{ForkOrigin, ForkPoint, LossStart};
    use rtdb_storage_encoding::coord::TimedCut;

    use super::*;
    use crate::protocol::{fields::read_provenance, pages::{birth_cut_evidence, frame_cut_evidence}};

    const SOURCE: [u8; 16] = [8; 16];
    const VERSION: u64 = 40;
    const TIME: i64 = 77;
    /// The versions of a database that begins at [`VERSION`].
    const LINE: i64 = VERSION as i64;

    fn point(source: [u8; 16]) -> ForkPoint {
        ForkPoint { cut: TimedCut { basis: Cut::new(source, VERSION), system_time: Timestamp(TIME) } }
    }

    fn successor(source: [u8; 16]) -> ForkedBirth {
        ForkedBirth::new(DATABASE, ForkOrigin::SucceedsLoss { lost: DatabaseId(source), start: LossStart::At(point(source)) }, terms()).unwrap()
    }

    fn branch() -> ForkedBirth { ForkedBirth::new(DATABASE, ForkOrigin::Branch { from: Cut::new(SOURCE, VERSION) }, terms()).unwrap() }

    fn import() -> ForkedBirth { ForkedBirth::imported(DATABASE, DatabaseId(SOURCE), point(SOURCE), ROOT, terms()).unwrap() }

    /// The packet of `birth` as the first record of a log whose versions lie `offset` above its positions.
    async fn begun(birth: ForkedBirth, offset: i64) -> CommittedPacket {
        PacketWriter::first(DATABASE, FrameCoordinates::aligned(offset)).await.birth(Birth::Forked(birth)).await
    }

    /// `birth` signed once more, after the first record of its log.
    async fn late(birth: ForkedBirth) -> CommittedPacket {
        let mut log = PacketWriter::first(DATABASE, FrameCoordinates::aligned(LINE)).await;
        log.birth(Birth::Forked(birth)).await;
        log.birth(Birth::Forked(birth)).await
    }

    /// The anchor of a birth cut over whichever frame `packet` ends with.
    fn stated_birth(packet: &CommittedPacket) -> proto::ReadCutEvidence {
        use proto::read_cut_evidence::{Anchor, Birth, Record};
        let mut evidence = frame_cut_evidence(packet, packet.last()).unwrap();
        let Some(Anchor::Record(Record { frame_digest })) = evidence.anchor.take() else { panic!("a record anchor") };
        evidence.anchor = Some(Anchor::Birth(Birth { frame_digest }));
        evidence
    }

    /// `evidence` under the seal of `other`, which another writer signed.
    fn forged(evidence: &proto::SealEvidence, other: &proto::SealEvidence) -> proto::SealEvidence {
        let ([segment, genesis, _], [_, _, seal]) = (evidence.batch_fields().unwrap(), other.batch_fields().unwrap());
        proto::SealEvidence { proof: Some(proto::CommitProof::batch(segment, genesis, seal)), ..evidence.clone() }
    }

    fn cut(position: u64) -> proto::Cut {
        proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE.0), position: Some(position), time_micros: Some(TIME) }
    }

    fn whole() -> Selection { Selection { tables: Vec::new(), windows: Vec::new() } }

    fn read(evidence: &proto::ReadCutEvidence, cut: proto::Cut) -> Result<Option<Verdict>> {
        let page = proto::ReadPage { cut: Some(cut), evidence: Some(evidence.clone()), ..Default::default() };
        verify_read_page(&page, DATABASE.0, &whole(), &ReadKind::Exact, &mut ClientState::default())
    }

    fn change(page: &proto::RowChangePage, after: u64) -> Result<Option<Verdict>> {
        verify_change_page(page, DATABASE.0, after, &whole(), &mut ClientState::default())
    }

    /// Whether this node lets `page` out as the answer of a live feed after `after`.
    fn served(page: &proto::RowChangePage, after: u64) -> bool {
        let open = crate::protocol::decode::data::DecodedChangesOpen::try_from(&proto::ChangesOpen {
            database_id: Bytes::copy_from_slice(&DATABASE.0), after, require_seal_evidence: true,
            until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
        }).unwrap();
        crate::verbs::data::change_page(page, &open, after, None, &crate::protocol::interests::InterestIndex::<()>::default()).is_ok()
    }

    #[tokio::test]
    async fn the_birth_record_opens_exactly_its_cut_and_returns_the_origin_and_the_root() {
        let cell = cell();
        for birth in [successor(SOURCE), branch(), import()] {
            let evidence = birth_cut_evidence(&begun(birth, LINE).await).unwrap();
            let endpoint = proto::Cut { time_micros: birth.point().unwrap().time_micros(), ..cut(VERSION) };
            let opened = verify_birth_cut(&evidence, &endpoint, DATABASE.0).unwrap();
            assert_eq!((opened.birth, opened.root), (birth, Some(ROOT)));
            let page = proto::ReadPage { cut: Some(endpoint.clone()), evidence: Some(evidence.clone()), ..Default::default() };
            assert_eq!(ReplyVerifier::new("cell", DATABASE.0, cell.identities()).birth_cut(&page).unwrap(), opened);
            assert!(ReplyVerifier::new("other", DATABASE.0, cell.identities()).birth_cut(&page).is_err());
            assert!(read_provenance(&endpoint, Some(&evidence), true).is_ok());
            for at in [VERSION - 1, VERSION + 1, 1, 0] {
                assert!(verify_birth_cut(&evidence, &cut(at), DATABASE.0).is_err(), "the record says nothing of version {at}");
                assert!(read_provenance(&cut(at), Some(&evidence), true).is_err());
            }
            let other_time = proto::Cut { time_micros: Some(TIME + 1), ..cut(VERSION) };
            assert!(verify_birth_cut(&evidence, &other_time, DATABASE.0).is_err(), "another time than the signed one");
        }
    }

    #[tokio::test]
    async fn an_inherited_cut_lies_at_or_below_the_birth() {
        let evidence = birth_cut_evidence(&begun(import(), LINE).await).unwrap();
        for at in [1, VERSION - 1, VERSION] {
            assert!(verify_inherited_cut(&evidence, &cut(at), DATABASE.0).is_ok());
        }
        for at in [0, VERSION + 1] {
            assert!(verify_inherited_cut(&evidence, &cut(at), DATABASE.0).is_err());
        }
        assert!(verify_inherited_cut(&evidence, &cut(VERSION - 1), SOURCE).is_err());
    }

    /// A successor answers for an erase of the database that was lost. The client takes the other name only with the signed
    /// birth that leads there.
    #[tokio::test]
    async fn a_receipt_of_an_ancestor_is_taken_only_with_the_signed_birth_that_leads_there() {
        use rtdb_adapter_api::evidence::answer::{seal_erasure, Origin};
        use rtdb_crypto::evidence::PoolSigner;
        let (cell, pool) = (cell(), PoolSigner::new(1, &[7; 32]));
        let birth = birth_cut_evidence(&begun(successor(SOURCE), LINE).await).unwrap();
        let opened = |issuer: [u8; 16], position: u64, lineage: Vec<proto::ReadCutEvidence>| {
            let erasure = rtdb_submit::submit::erasure_id(Version(position), 0);
            let mut receipt = proto::ErasureCertificate {
                erasure_id: Bytes::copy_from_slice(&erasure), erased_at_micros: Some(TIME),
                status: Some(proto::erasure_certificate::Status::Destroyed as i32), proof: Bytes::new(),
            };
            seal_erasure(&mut receipt, &DATABASE.0, &issuer, Origin { cell: "cell", pool: "pool" }, &pool).unwrap();
            let reply = proto::EraseStatusReply {
                database_id: Bytes::copy_from_slice(&DATABASE.0), issuer_lineage: lineage.iter().map(|proof| prost::Message::encode_to_vec(proof).into()).collect(),
                outcome: Some(proto::erase_status_reply::Outcome::Certificate(receipt)), ..Default::default()
            };
            ReplyVerifier::new("cell", DATABASE.0, cell.identities())
                .erasure_certificate(&reply, &erasure, "pool", &pool.slot()).map(|(_, issuer)| issuer)
        };
        assert_eq!(opened(SOURCE, VERSION, vec![birth.clone()]).unwrap(), SOURCE);
        assert_eq!(opened(DATABASE.0, VERSION + 1, Vec::new()).unwrap(), DATABASE.0);
        assert!(opened(SOURCE, VERSION, Vec::new()).is_err(), "a name on the node's word");
        assert!(opened([6; 16], VERSION, vec![birth.clone()]).is_err(), "the birth names another source");
        assert!(opened(SOURCE, VERSION + 1, vec![birth.clone()]).is_err(), "a position after the birth");
        assert!(opened(SOURCE, VERSION, vec![birth.clone(), birth]).is_err(), "a birth of the wrong child");
    }

    #[tokio::test]
    async fn a_birth_never_passes_for_a_record_of_its_cut() {
        let packet = begun(successor(SOURCE), LINE).await;
        assert!(read(&birth_cut_evidence(&packet).unwrap(), cut(VERSION)).is_err(), "a caller that asks for a record gets no birth");
        let relabelled = frame_cut_evidence(&packet, BIRTH).unwrap();
        assert!(read(&relabelled, cut(VERSION)).is_err(), "nor under the name of a record");
        assert!(verify_birth_cut(&relabelled, &cut(VERSION), DATABASE.0).is_err());
        assert!(read_provenance(&cut(VERSION), Some(&relabelled), true).is_err());
    }

    /// The record is a frame of its own version, one above the cut it states, as a read and a page that end there name it.
    #[tokio::test]
    async fn a_birth_record_is_the_frame_of_its_own_version_and_of_no_other() {
        for birth in [successor(SOURCE), branch(), import()] {
            let own = frame_cut_evidence(&begun(birth, LINE).await, BIRTH).unwrap();
            assert!(read_provenance(&cut(VERSION + 1), Some(&own), true).is_ok(), "what the server lets out");
            assert_eq!(read(&own, cut(VERSION + 1)).unwrap(), Some(Verdict::SingleLog { at: BIRTH.0 }), "opens at the client");
            for at in [VERSION, VERSION + 2] {
                assert!(read(&own, cut(at)).is_err(), "the record is no frame of version {at}");
            }
            let end = |at| proto::RowChangePage {
                after: VERSION, through: Some(cut(at)), sealed: own.sealed.clone(), frame: own.frame.clone(), ..Default::default()
            };
            assert!(change(&end(VERSION + 1), VERSION).is_ok() && change(&end(VERSION + 2), VERSION).is_err());
        }
        let late = late(successor(SOURCE)).await;
        assert!(read(&frame_cut_evidence(&late, late.last()).unwrap(), cut(VERSION + 2)).is_err(), "a birth stands only at the start of its log");
    }

    #[tokio::test]
    async fn a_birth_of_another_source_database_origin_or_place_is_told_apart() {
        async fn opened(birth: ForkedBirth) -> rtdb_adapter_api::evidence::certificate::BirthCut {
            let endpoint = proto::Cut { time_micros: birth.point().unwrap().time_micros(), ..cut(VERSION) };
            verify_birth_cut(&birth_cut_evidence(&begun(birth, LINE).await).unwrap(), &endpoint, DATABASE.0).unwrap()
        }
        assert_eq!(opened(successor(SOURCE)).await.succeeds_loss().unwrap(), DatabaseId(SOURCE));
        assert_eq!(opened(successor([6; 16])).await.succeeds_loss().unwrap(), DatabaseId([6; 16]), "the caller compares the source it lost");
        assert!(opened(branch()).await.succeeds_loss().is_err(), "a branch does not stand in for a loss successor");

        let honest = birth_cut_evidence(&begun(successor(SOURCE), LINE).await).unwrap();
        let other = proto::Cut { database_id: Bytes::from_static(&SOURCE), ..cut(VERSION) };
        assert!(verify_birth_cut(&honest, &other, SOURCE).is_err(), "the source's own cut is not this record's");
        assert!(verify_birth_cut(&honest, &cut(VERSION), SOURCE).is_err());
        assert!(verify_birth_cut(&honest, &other, DATABASE.0).is_err());

        let late = stated_birth(&late(successor(SOURCE)).await);
        assert!(verify_birth_cut(&late, &cut(VERSION), DATABASE.0).is_err(), "a birth is the first frame of its log");
        let stranger = birth_cut_evidence(&begun(successor(SOURCE), LINE).await).unwrap();
        let sealed = forged(honest.sealed.as_ref().unwrap(), stranger.sealed.as_ref().unwrap());
        let forged = proto::ReadCutEvidence { sealed: Some(sealed), ..honest };
        assert!(verify_birth_cut(&forged, &cut(VERSION), DATABASE.0).is_err());
        let elsewhere = stated_birth(&begun(import(), 0).await);
        assert!(verify_birth_cut(&elsewhere, &cut(VERSION), DATABASE.0).is_err(), "an import numbers its versions from its cut");
    }

    #[tokio::test]
    async fn a_fork_birth_tells_apart_what_it_refuses() {
        let fork = |packet: &CommittedPacket| {
            let (sealed, frame) = shown(packet, packet.last().0);
            proto::ForkBirthEvidence { sealed: Some(sealed), frame: Some(frame) }
        };
        let honest = fork_birth(&begun(branch(), LINE).await).unwrap();
        assert_eq!(verify_fork_birth(&honest), Ok(branch()));
        assert_eq!(verify_fork_birth(&fork(&begun(import(), LINE).await)), Ok(import()));

        let (_, created) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
        assert_eq!(verify_fork_birth(&fork(&created)), Err(Invalid::Malformed.anomaly()), "a created database is no fork");
        let sealed = honest.sealed.as_ref().unwrap();
        let under = |sealed| proto::ForkBirthEvidence { sealed: Some(sealed), ..honest.clone() };
        assert_eq!(verify_fork_birth(&under(covering(sealed))), Err(Invalid::Malformed.anomaly()));

        assert_eq!(verify_fork_birth(&fork(&begun(import(), 0).await)), Err(Invalid::Seal.anomaly()), "the import opens elsewhere");
        assert_eq!(verify_fork_birth(&fork(&late(branch()).await)), Err(Invalid::Seal.anomaly()), "a birth begins its log");

        let stranger = fork_birth(&begun(branch(), LINE).await).unwrap();
        assert!(verify_fork_birth(&under(forged(sealed, stranger.sealed.as_ref().unwrap()))).is_err());
        let [_, genesis, seal] = sealed.batch_fields().unwrap();
        let other = proto::SealEvidence { proof: Some(proto::CommitProof::batch(&[1; 16], genesis, seal)), ..sealed.clone() };
        assert_eq!(verify_fork_birth(&under(other)), Err(Invalid::Malformed.anomaly()), "a genesis of another segment");
    }

    /// A lane that starts below the birth takes two inherited pages, then one of this database's own frames.
    #[tokio::test]
    async fn a_lane_that_starts_below_the_birth_passes_it() {
        let cell = cell();
        let verifier = ReplyVerifier::new("cell", DATABASE.0, cell.identities());
        let mut log = PacketWriter::first(DATABASE, FrameCoordinates::aligned(LINE)).await;
        let birth = birth_cut_evidence(&log.birth(Birth::Forked(successor(SOURCE))).await).unwrap();
        let inherited = |after, through| proto::RowChangePage {
            after, through: Some(cut(through)), inherited: Some(birth.clone()), ..Default::default()
        };
        for (after, through) in [(VERSION - 9, VERSION - 5), (VERSION - 5, VERSION)] {
            let page = inherited(after, through);
            assert!(served(&page, after));
            assert_eq!(verifier.inherited_page(&page, after).unwrap().succeeds_loss().unwrap(), DatabaseId(SOURCE));
            assert!(change(&page, after).is_err(), "it does not pass for a sealed page");
            assert!(verifier.inherited_page(&page, after + 1).is_err(), "another resume position");
            let bare = proto::RowChangePage { inherited: None, ..page };
            assert!(!served(&bare, after) && change(&bare, after).is_err(), "a page without evidence never leaves as a sealed one");
        }
        let past = inherited(VERSION, VERSION + 2);
        assert!(!served(&past, VERSION) && verifier.inherited_page(&past, VERSION).is_err(), "the record vouches for nothing above its cut");
        let late = proto::RowChangePage { through: Some(proto::Cut { time_micros: Some(TIME + 1), ..cut(VERSION) }), ..inherited(VERSION - 5, VERSION) };
        assert!(verifier.inherited_page(&late, VERSION - 5).is_err(), "at the birth cut the time is signed");

        let (sealed, frame) = shown(&log.commit(TIME).await, 2);
        let own = proto::RowChangePage {
            after: VERSION, through: Some(cut(VERSION + 2)), sealed: Some(sealed), frame: Some(frame), ..Default::default()
        };
        assert!(served(&own, VERSION) && change(&own, VERSION).is_ok());
        assert!(verifier.inherited_page(&own, VERSION).is_err());
        let both = proto::RowChangePage { inherited: Some(birth.clone()), ..own };
        assert!(!served(&both, VERSION) && change(&both, VERSION).is_err(), "a page carries one kind of evidence");
    }

    #[tokio::test]
    async fn a_page_states_the_time_that_its_frame_signs() {
        let mut log = PacketWriter::first(DATABASE, FrameCoordinates::aligned(LINE)).await;
        log.birth(Birth::Forked(import())).await;
        let own = frame_cut_evidence(&log.commit(TIME).await, Lsn(2)).unwrap();
        let at = |time_micros| proto::Cut { time_micros, ..cut(VERSION + 2) };
        let page = |time_micros| proto::RowChangePage {
            after: VERSION, through: Some(at(time_micros)), sealed: own.sealed.clone(), frame: own.frame.clone(), ..Default::default()
        };
        assert!(read(&own, at(Some(TIME))).is_ok() && change(&page(Some(TIME)), VERSION).is_ok());
        for other in [None, Some(TIME + 1), Some(TIME - 1)] {
            assert!(read(&own, at(other)).is_err() && change(&page(other), VERSION).is_err(), "{other:?}");
        }
    }

    /// An import counts its versions on from its cut, so version 42 is its log position 2.
    #[tokio::test]
    async fn an_import_proves_its_own_later_positions_by_version() {
        let mut log = PacketWriter::first(DATABASE, FrameCoordinates::aligned(LINE)).await;
        log.birth(Birth::Forked(import())).await;
        let evidence = frame_cut_evidence(&log.commit(TIME).await, Lsn(2)).unwrap();
        let provenance = |position| read_provenance(&cut(position), Some(&evidence), true);
        assert!(provenance(VERSION + 2).is_ok());
        for wrong in [2, VERSION + 1, VERSION + 3] {
            assert!(provenance(wrong).is_err(), "the frame is not of version {wrong}");
        }
        let changes = |through| proto::RowChangePage {
            after: VERSION + 1, through: Some(cut(through)), sealed: evidence.sealed.clone(), frame: evidence.frame.clone(), ..Default::default()
        };
        assert!(served(&changes(VERSION + 2), VERSION + 1));
        assert!(!served(&changes(VERSION + 3), VERSION + 1));
    }
}

mod audited_page {
    use rtdb_adapter_api::{
        evidence::audit::{canonical_row_bytes, verify_audited_read_page},
        typed::rows::{ReadExtra, ReadExtras, encode},
    };
    use {rtdb_frame_evidence::{audit::{AuditScope, PUBLICATION_DIR_COMMITMENT_PREFIX, audit_dir_commitment, audit_page_leaf, audit_row_leaf, catalog_page_digest}, frame_header::audit_row_salt}, rtdb_storage_encoding::merkle::{RangeProof, TreeRoot}};
    use rtdb_schema::model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime, Value};

    use super::*;
    use proto::row_audit_proof::Source;

    fn wire(bytes: &[u8]) -> Bytes { Bytes::copy_from_slice(bytes) }

    /// The last frame of `packet`, as a proof shows it.
    fn sealed(packet: &CommittedPacket) -> proto::owner_frame::Sealed {
        let (sealed, frame) = shown(packet, packet.last().0);
        proto::owner_frame::Sealed { sealed: Some(sealed), frame: Some(frame) }
    }

    fn opening(salt: [u8; 32], plaintext: &[u8]) -> proto::AuditRecordOpening {
        proto::AuditRecordOpening { record_salt: wire(&salt), record_plaintext: wire(plaintext), commitment_offset: Some(4) }
    }

    fn tree(root: TreeRoot) -> Option<proto::AuditTreeRoot> { Some(proto::AuditTreeRoot { root: wire(&root.root), size: root.size }) }

    fn only(leaf: [u8; 32]) -> (TreeRoot, Option<proto::AuditRangeProof>) {
        let proof = RangeProof::prove(&[leaf], 0, 1).unwrap();
        let siblings = |hashes: &[[u8; 32]]| hashes.iter().map(|hash| wire(hash)).collect();
        (TreeRoot::of(&[leaf]), Some(proto::AuditRangeProof { first: proof.first, left: siblings(&proof.left), right: siblings(&proof.right) }))
    }

    fn rows(origin: u64) -> (Vec<u8>, proto::Answer) {
        let def = TableDef {
            table: TableName::new("app", "audited").unwrap(),
            columns: vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
            valid_mode: true.into(), expires: true, indexes: Vec::new(), primary_key: vec!["_id".into()], partition_by: None,
        };
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: Vec::new(), suffix: vec![origin as u8] }, units: Default::default(), valid: ValidTime { from: 1, to: None }, expires: None,
            columns: [("n".to_owned(), Value::Int64(42))].into(),
        };
        let bytes = canonical_row_bytes(&row, origin);
        let arrow_ipc = encode(&def, &[row], Some(ReadExtras::Rows(&[ReadExtra { origin, ..Default::default() }]))).unwrap();
        let rows = proto::answer::Rows { arrow_ipc, ..Default::default() };
        (bytes, proto::Answer { answer: Some(proto::answer::Answer::Rows(rows)), ..Default::default() })
    }

    /// A page at version 3 with a row that version 3 wrote and one of a file that version 2 published, each bound.
    async fn page() -> proto::ReadPage {
        let (live_bytes, live_answer) = rows(3);
        let (salt, row_salt) = ([5; 32], audit_row_salt(&[5; 32]));
        let (row_root, row_proof) = only(audit_row_leaf(&row_salt, 0, &live_bytes));
        let live_record = [b"row:".as_slice(), &row_root.root].concat();
        let (live_root, live_proof) = (tree(row_root), row_proof);

        let (kept_bytes, kept_answer) = rows(2);
        let (page_salt, page_digest, dir_salt) = ([1; 32], [2; 32], [3; 32]);
        let (row_root, row_proof) = only(audit_row_leaf(&page_salt, 0, &kept_bytes));
        let (dir_tree, dir_proof) = only(audit_page_leaf(0, &page_digest, &page_salt, &row_root));
        let file = [PUBLICATION_DIR_COMMITMENT_PREFIX.as_slice(), &audit_dir_commitment(&dir_salt, &dir_tree)].concat();
        let table = catalog_page_digest(&file);
        let top = catalog_page_digest(&table);
        let top_digest = catalog_page_digest(&top);
        let record = [b"top:".as_slice(), &top_digest].concat();
        let (mut log, _) = PacketWriter::created(DATABASE, FrameCoordinates::default()).await;
        let publication = sealed(&log.commit_record(2, [6; 32], &record).await);
        let origin = sealed(&log.commit_record(3, salt, &live_record).await);
        let live = proto::LiveRowProof {
            row_index: 0, row_salt: wire(&row_salt), row_root: live_root, row_proof: live_proof, origin_frame: Some(origin.clone()),
            record_opening: Some(opening(salt, &live_record)),
        };
        let persisted = proto::PageRowProof {
            row_index: 0, page_salt: wire(&page_salt), row_root: tree(row_root), row_proof, page_index: 0, page_digest: wire(&page_digest),
            dir_salt: wire(&dir_salt), dir_tree: tree(dir_tree), dir_proof,
            catalog_path: Some(proto::CatalogPathProof {
                file_descriptor_bytes: wire(&file), dir_commitment_offset: 0, leaf_page_bytes: wire(&file), file_in_leaf_offset: 0,
                table_page_bytes: wire(&table), leaf_digest_in_table_offset: 0, top_page_bytes: wire(&top), table_digest_in_top_offset: 0,
                top_digest: wire(&top_digest), root_publish_frame: Some(publication),
                root_publish_opening: Some(opening([6; 32], &record)),
            }),
        };
        let proof = |answer_index, source| proto::RowAuditProof { answer_index, row_ordinal: 0, source: Some(source) };
        proto::ReadPage {
            cut: Some(proto::Cut { database_id: wire(&DATABASE.0), position: Some(3), time_micros: Some(3) }),
            answers: vec![live_answer, kept_answer],
            audit: Some(proto::ReadAuditEvidence {
                cut_frame: Some(origin), quorum_anchor: None,
                row_proofs: vec![proof(0, Source::Live(live)), proof(1, Source::Persisted(persisted))],
            }),
            ..Default::default()
        }
    }

    fn live(page: &mut proto::ReadPage) -> &mut proto::LiveRowProof {
        let Some(Source::Live(proof)) = &mut page.audit.as_mut().unwrap().row_proofs[0].source else { panic!("the first row is live") };
        proof
    }

    fn path(page: &mut proto::ReadPage) -> &mut proto::CatalogPathProof {
        let Some(Source::Persisted(proof)) = &mut page.audit.as_mut().unwrap().row_proofs[1].source else { panic!("the second row is stored") };
        proof.catalog_path.as_mut().unwrap()
    }

    #[tokio::test]
    async fn an_audited_page_verifies_only_with_every_part_of_every_binding() {
        let cell = cell();
        let scope = AuditScope { cell: "cell", database: DATABASE.0, identities: cell.identities() };
        let honest = page().await;
        let verified = verify_audited_read_page(&honest, scope).unwrap();
        assert_eq!((verified.cut_version, verified.writer, verified.quorum_holds_cut), (3, [1; 32], false));

        let refused = |lacks: &str, take: fn(&mut proto::ReadPage)| {
            let mut page = honest.clone();
            take(&mut page);
            assert!(verify_audited_read_page(&page, scope).is_err(), "{lacks}");
        };
        refused("the proofs", |page| page.audit = None);
        refused("the frame of the cut", |page| page.audit.as_mut().unwrap().cut_frame = None);
        refused("the opening of a live row", |page| live(page).record_opening = None);
        refused("the offset in it", |page| live(page).record_opening.as_mut().unwrap().commitment_offset = None);
        refused("the frame that published the root", |page| path(page).root_publish_frame = None);
        refused("its opening", |page| path(page).root_publish_opening = None);
        refused("the offset in that", |page| path(page).root_publish_opening.as_mut().unwrap().commitment_offset = None);
        refused("a row", |page| { page.answers.clear(); page.audit.as_mut().unwrap().row_proofs.clear(); });
        refused("the proof of a count", |page| page.answers.push(proto::Answer {
            answer: Some(proto::answer::Answer::Count(3)), ..Default::default()
        }));
        refused("the row that was proved", |page| page.answers[0] = rows(2).1);
    }

    #[tokio::test]
    async fn an_audited_page_of_a_writer_that_nobody_certified_is_refused() {
        use rtdb_identity::{UrnSubjectCodec, cell_authority::CellAuthority, local::LocalAuthority};

        let page = page().await;
        let authority = LocalAuthority::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), std::time::Duration::from_secs(3600),
            UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let root = rtdb_net::tls::pem::encode("CERTIFICATE", authority.root()).into_bytes();
        let stranger = CellAuthority::from_pem(&root, &root).unwrap();
        let scope = AuditScope { cell: "cell", database: DATABASE.0, identities: &stranger };
        assert_eq!(verify_audited_read_page(&page, scope), Err(Invalid::Writer.anomaly()));
        let cell = cell();
        assert!(verify_audited_read_page(&page, AuditScope { identities: cell.identities(), ..scope }).is_ok(),
            "the same page under the authority that certified its writer");
    }
}

mod single_log_recovery {
    use rtdb_adapter_api::evidence::recovery_envelope::{
        RecoveryCertificateEnvelope, RecoveryPoint, RecoveryTrustRoots, verify_recovery_certificate,
    };
    use rtdb_frame_evidence::frame_header::{DecisionKind, LOCAL_CELL};
    use uuid::Uuid;

    use super::*;

    /// The first frame of the log of [`DATABASE`] in `cell`, which stands at version 1, and the digest that names it.
    async fn first_frame(cell: &str, kind: DecisionKind, ordinal: u32) -> (ExactFrame, [u8; 32]) {
        let scope = Scope { cell: cell.to_owned().try_into().unwrap(), ..CellLogs::scope() };
        let packet = PacketWriter::first_in(&scope, DATABASE, FrameCoordinates::default()).await
            .commit_local(Version(1), kind, ordinal).await;
        (exact_frame(&packet, Lsn(1)).unwrap(), opening_at(&packet, Lsn(1)).unwrap().header.digest())
    }

    fn envelope(shown: &ExactFrame, commit: Option<proto::CommitProof>) -> RecoveryCertificateEnvelope {
        let frame = proto::owner_frame::Sealed { sealed: Some(shown.sealed.clone()), frame: Some(shown.frame.clone()) };
        RecoveryCertificateEnvelope::single_log(frame, commit)
    }

    async fn certified(cell: &str, kind: DecisionKind, ordinal: u32) -> RecoveryCertificateEnvelope {
        let (shown, _) = first_frame(cell, kind, ordinal).await;
        envelope(&shown, Some(shown.commit.clone()))
    }

    #[tokio::test]
    async fn a_single_log_certifies_the_version_of_its_committed_frame() {
        let cell = cell();
        let own = Uuid::from_bytes(DATABASE.0);
        let roots = |database| RecoveryTrustRoots::SingleLog { database, writers: cell.identities() };
        let (shown, digest) = first_frame(LOCAL_CELL, DecisionKind::Submit, 0).await;
        let committed = envelope(&shown, Some(shown.commit.clone()));
        let recovered = verify_recovery_certificate(&committed, roots(own)).unwrap();
        assert_eq!(recovered.digest(), digest);
        assert_eq!(recovered.points(), [RecoveryPoint { database: own, position: 1, version: 1, time: None }]);

        assert!(verify_recovery_certificate(&committed, roots(Uuid::from_u128(8))).is_err(), "the log of another database");
        let hosted = certified("cell", DecisionKind::Submit, 0).await;
        assert!(verify_recovery_certificate(&hosted, roots(own)).is_err(), "a hosted Cell answers with its quorum");
        let stationary = certified(LOCAL_CELL, DecisionKind::Register, 1).await;
        assert!(verify_recovery_certificate(&stationary, roots(own)).is_err(), "a stationary decision made no version");
        assert!(verify_recovery_certificate(&envelope(&shown, None), roots(own)).is_err(), "a signature shows no commit");
    }

    #[tokio::test]
    async fn a_single_log_never_stands_in_for_a_quorum() {
        let single = certified(LOCAL_CELL, DecisionKind::Submit, 0).await;
        let view = rtdb_adapter_api::peer::observation::v1::CellRecoveryView::default();
        let refused = verify_recovery_certificate(&single, RecoveryTrustRoots::HostedQuorum { cell: LOCAL_CELL, view: &view }).unwrap_err();
        assert!(refused.to_string().contains("Downgrade"));
        assert!(single.open_hosted_quorum().is_err());
    }
}
