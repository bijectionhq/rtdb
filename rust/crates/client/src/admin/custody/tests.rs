use super::*;
use proto::{database_status::{State, Terminal}, named_database::Birth as Answer, suspension::Freeze};
use rtdb_history::lineage::{AudienceDigest, BirthStatement, BirthTerms, ForkedBirth};
use rtdb_value::error::{Code, ForbiddenKind};
use rtdb_wire::error_codec::{decode_anomaly, encode_anomaly};

const DB: DatabaseId = DatabaseId([7; 16]);
const PARENT: DatabaseId = DatabaseId([3; 16]);
const EPOCH: WriterEpoch = WriterEpoch(4);

fn trust() -> TrustBundle {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let pem = ca.self_signed(&KeyPair::generate().unwrap()).unwrap().pem();
    let mut out = rtdb_crypto::cbor::Writer::new();
    out.array(5).str("cell").bytes(pem.as_bytes()).bytes(pem.as_bytes()).array(0).array(0);
    TrustBundle::from_bytes(crate::CellName::try_from("cell".to_owned()).unwrap(), &out.finish()).unwrap()
}

fn key(byte: u8) -> OrderKey { OrderKey::from_bytes(vec![byte; 24]).unwrap() }

fn terms() -> BirthTerms {
    BirthTerms { statement: BirthStatement::new([1; 32]).unwrap(), audience: AudienceDigest::new([2; 32]) }
}

fn receipt() -> BirthReceipt {
    BirthReceipt {
        birth: Birth::Created { database: DB, writer_epoch: EPOCH, terms: terms() },
        born_at: Version(1), digest: [9; 32], proof: Bytes::from_static(b"record"),
    }
}

fn branch(from: Cut) -> BirthReceipt {
    BirthReceipt { birth: Birth::Forked(ForkedBirth::new(DB, ForkOrigin::Branch { from }, terms()).unwrap()), ..receipt() }
}

#[test]
fn first_create_and_replay_bind_the_same_signed_statement_and_id() {
    let order = CreateDatabase { database: DB, name: "books".into(), statement: [1; 32] };
    let reply = |birth| proto::NamedDatabase { name: order.name.clone(), database_id: DB.0.to_vec(), basis: None, birth };
    let verify = |proof: Bytes| {
        assert_eq!(proof.as_ref(), receipt().as_bytes());
        Ok(receipt())
    };
    let first = reply(Some(Answer::Created(receipt().as_bytes().to_vec())));
    let again = reply(Some(Answer::AlreadyBorn(receipt().as_bytes().to_vec())));
    assert_eq!(created(&order, first.clone(), verify), Ok(CreateOutcome::Created(receipt())));
    assert_eq!(created(&order, again.clone(), verify), Ok(CreateOutcome::AlreadyBorn(receipt())));
    let wrong = CreateDatabase { statement: [2; 32], ..order.clone() };
    assert_eq!(created(&wrong, again, verify), Err(malformed()));
    assert_eq!(created(&order, reply(None), verify), Err(malformed()));
    assert_eq!(created(&order, reply(Some(Answer::Forked(vec![]))), verify), Err(malformed()));
    assert_eq!(created(&order, first.clone(), |_| Ok(branch(Cut::new(PARENT.0, 3)))), Err(malformed()));
    let trust = trust();
    assert!(created(&order, first, |proof| BirthReceipt::verify(DB, proof, &trust)).unwrap_err().prior_use_unknown());
}

fn reported(code: Code) -> Anomaly {
    let mut wire = encode_anomaly(&Anomaly::from_code(code, "diagnostic"));
    wire.diagnostic_code.clear();
    decode_anomaly(&wire)
}

#[test]
fn only_the_matching_spent_fact_survives_the_admin_error_round_trip() {
    let unborn = reported(public::BIRTH_ENDED_UNBORN.code());
    let spent = reported(public::FORK_ID_SPENT.code());
    assert_eq!(create_refusal(unborn.clone()), Ok(CreateOutcome::IdSpent));
    assert_eq!(fork_refusal(unborn.clone()), Err(unborn));
    assert_eq!(fork_refusal(spent.clone()), Ok(ForkOutcome::IdSpent));
    assert_eq!(create_refusal(spent.clone()), Err(spent));
    let mut mixed = encode_anomaly(&Anomaly::from_code(public::FORK_ID_SPENT.code(), "both"));
    mixed.birth_ended_unborn = true;
    assert!(fork_refusal(decode_anomaly(&mixed)).is_err());
    assert!(create_refusal(decode_anomaly(&mixed)).is_err());
}

#[test]
fn a_masked_denial_a_key_collision_and_a_bad_reply_never_spend_the_id() {
    for error in [
        reported(public::ID_TAKEN.code()), reported(public::KEY_CONFLICT.code()), malformed(),
        Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "rtdb.multi/planned-ended"),
        reported(Kind::NotFound(NotFoundKind::NotFound).code()), reported(Kind::Conflict(ConflictKind::Conflict).code()),
    ] {
        assert_eq!(create_refusal(error.clone()), Err(error.clone()));
        assert_eq!(fork_refusal(error.clone()), Err(error));
    }
}

#[test]
fn unavailable_retries_the_create_and_retired_or_undone_cuts_only_settle_a_fork() {
    for error in [reported(Kind::Unavailable(UnavailableKind::Unavailable).code()), crate::answers::unanswered()] {
        assert_eq!(create_refusal(error.clone()), Ok(CreateOutcome::BirthInProgress));
        assert_eq!(fork_refusal(error.clone()), Err(error));
    }
    for error in [
        reported(Kind::NotFound(NotFoundKind::NotRetained).code()), Anomaly::from_code(public::CUT_RETIRED.code(), "retired"),
        Anomaly::from_code(Kind::Conflict(ConflictKind::CutUndone).code(), "undone"),
        Anomaly::from_code(Kind::Conflict(ConflictKind::EraseRetired).code(), "erased"),
    ] {
        assert_eq!(fork_refusal(error.clone()), Ok(ForkOutcome::ParentCutGone));
        assert_eq!(create_refusal(error.clone()), Err(error));
    }
}

#[test]
fn a_branch_proves_the_parent_database_and_exact_version_in_the_child_birth() {
    let order = ForkDatabase { key: key(1), parent: PARENT, at: Version(9), name: "child".into(), child: DB };
    let cut = Cut::new(PARENT.0, 9);
    assert_eq!(forked(&order, branch(cut)), Ok(ForkOutcome::Forked(ForkReceipt { parent_cut: cut, birth: branch(cut) })));
    for other in [receipt(), branch(Cut::new(PARENT.0, 8)), branch(Cut::new([6; 16], 9))] {
        assert_eq!(forked(&order, other), Err(malformed()));
    }
    assert_eq!(forked(&ForkDatabase { child: DatabaseId([8; 16]), ..order }, branch(cut)), Err(malformed()));
}

fn cut(position: u64) -> tables::Cut {
    tables::Cut { database_id: Bytes::copy_from_slice(&DB.0), position: Some(position), time_micros: None }
}

#[test]
fn the_lineage_observation_must_cover_the_birth_and_retained_floor() {
    let observed = |floor, epoch, head| VerifiedLineage::observed(DB, receipt(), Version(floor), epoch, head);
    assert_eq!(observed(3, Some(5), Some(cut(7))), Ok(VerifiedLineage {
        database_id: DB, birth: receipt(), writer_epoch: WriterEpoch(5), retained_floor: Version(3), head_cut: Cut::new(DB.0, 7),
    }));
    assert!(observed(8, Some(5), Some(cut(7))).is_err());
    assert!(observed(0, Some(5), Some(cut(0))).is_err());
    for epoch in [None, Some(0), Some(3)] { assert!(observed(0, epoch, Some(cut(7))).is_err()); }
    for head in [None, Some(tables::Cut { position: None, ..cut(7) }), Some(tables::Cut { database_id: Bytes::new(), ..cut(7) })] {
        assert!(observed(0, Some(5), head).is_err());
    }
}

fn scope() -> tables::ScopeRef { tables::ScopeRef { database_id: cut(0).database_id, writer_epoch: EPOCH.0 } }

fn suspension(key: OrderKey, kind: fn(Vec<u8>) -> Freeze) -> proto::Suspension {
    let receipt = peer::SuspensionReceipt {
        scope: Some(tables::ServingScope { r#ref: Some(scope()), cell: "cell".into(), pool: "pool".into() }),
        retry_key: Bytes::copy_from_slice(key.as_bytes()), fence_cut: Some(cut(0)), fence_head_version: 6,
        cut_evidence: Some(tables::ReadCutEvidence {
            anchor: Some(tables::read_cut_evidence::Anchor::Genesis(tables::Empty {})), ..Default::default()
        }),
        sealed: None,
    };
    proto::Suspension {
        token: scope().encode_to_vec(), retry_key: key.as_bytes().to_vec(), freeze: Some(kind(receipt.encode_to_vec())),
        fence: Some(proto::Cut { database_id: DB.0.to_vec(), position: Some(0), time_micros: None }),
    }
}

#[test]
fn a_freeze_recovers_the_standing_key_and_never_uses_an_ended_epoch_as_a_token() {
    let order = SuspendDatabase { database: DB, key: key(1) };
    let trust = trust();
    let check = |reply| frozen(&order, EPOCH, reply, &trust);
    let FreezeOutcome::Frozen(own) = check(suspension(key(1), Freeze::Frozen)).unwrap() else { panic!() };
    assert_eq!(own.epoch, EPOCH);
    assert_eq!(own.fence_cut, Standing { version: Version(0), time: None });
    assert_eq!(own.suspension.key(), &order.key);
    let FreezeOutcome::AlreadySuspended(held) = check(suspension(key(2), Freeze::AlreadySuspended)).unwrap() else { panic!() };
    assert_eq!(held.suspension.key(), &key(2));
    assert_eq!(held.fence_cut, held.suspension.fence());
    assert!(!held.as_bytes().is_empty());
    let ended = proto::Suspension { freeze: Some(Freeze::EpochEnded(scope().encode_to_vec())), ..Default::default() };
    assert_eq!(check(ended.clone()), Ok(FreezeOutcome::EpochEnded));
    assert!(frozen(&order, WriterEpoch(5), ended.clone(), &trust).is_err());
    assert!(check(proto::Suspension { retry_key: key(1).as_bytes().to_vec(), ..ended.clone() }).is_err());
    assert!(check(proto::Suspension { token: vec![1], ..ended }).is_err());
}

#[test]
fn a_freeze_rejects_another_epoch_key_token_or_cut_and_missing_evidence() {
    let order = SuspendDatabase { database: DB, key: key(1) };
    let trust = trust();
    let good = suspension(key(1), Freeze::Frozen);
    assert!(frozen(&order, WriterEpoch(3), good.clone(), &trust).is_err());
    let mut later = good.clone();
    later.fence.as_mut().unwrap().position = Some(8);
    for bad in [
        later, suspension(key(2), Freeze::Frozen), proto::Suspension { freeze: None, ..good.clone() },
        proto::Suspension { token: vec![1], ..good.clone() }, proto::Suspension { freeze: Some(Freeze::Frozen(vec![])), ..good },
    ] {
        assert_eq!(frozen(&order, EPOCH, bad, &trust), Err(malformed()));
    }
}

#[test]
fn only_a_sealed_end_with_its_own_final_cut_settles() {
    let reply = |state: State, terminal| proto::DatabaseStatus {
        state: state as i32, database_id: DB.0.to_vec(), head_version: Some(8), terminal,
    };
    let seal = proto::TerminalSeal {
        successor: PARENT.0.to_vec(), capture_digest: vec![4; 32], evidence_digest: vec![5; 32],
        final_cut: Some(proto::Cut { database_id: DB.0.to_vec(), position: Some(7), time_micros: Some(1) }),
        sealed_batch: Some(vec![6; 24]), ..Default::default()
    };
    let read = |seal| terminal(DB, reply(State::Ended, Some(Terminal::Sealed(seal))));
    assert_eq!(terminal(DB, reply(State::Serving, None)), Ok(EvidenceSettlement::Pending));
    assert_eq!(terminal(DB, reply(State::Ended, Some(Terminal::AwaitingEvidence(true)))), Ok(EvidenceSettlement::Pending));
    assert_eq!(terminal(DB, reply(State::Serving, Some(Terminal::AwaitingEvidence(true)))), Err(malformed()));
    assert_eq!(terminal(DB, reply(State::Ended, Some(Terminal::AwaitingEvidence(false)))), Err(malformed()));
    assert_eq!(terminal(DB, reply(State::Ended, None)), Err(Anomaly::ended()));
    assert!(terminal(DB, reply(State::Serving, Some(Terminal::Sealed(seal.clone())))).is_err());
    let EvidenceSettlement::Settled(record) = read(seal.clone()).unwrap() else { panic!() };
    assert_eq!((record.database_id, record.head_version, record.successor), (DB, 8, PARENT));
    assert_eq!(record.final_cut.version, Version(7));
    assert_eq!(record.capture_digest, [4; 32]);
    assert!(read(proto::TerminalSeal { successor: DB.0.to_vec(), ..seal.clone() }).is_err());
    assert!(read(proto::TerminalSeal { sealed_batch: Some(vec![]), ..seal.clone() }).is_err());
    assert!(read(proto::TerminalSeal { sealed_batch: None, ..seal.clone() }).is_err());
    assert!(read(proto::TerminalSeal { evidence_digest: vec![3; 31], ..seal.clone() }).is_err());
    assert!(read(proto::TerminalSeal { final_cut: None, ..seal }).is_err());
}
