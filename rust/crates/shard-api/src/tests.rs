//! The service and its client over an in-memory duplex pipe: the codec, the roles, and a refusal that keeps its kind.

use std::{io, sync::Arc};

use rtdb_fold_persisted::history::DbHead;
use rtdb_format::log_record::{Record, shard::ShardId};
use rtdb_tx::{system_time::TimeReq, time_window::{TimeWindow, WindowFit}};
use rtdb_value::{coord::{Version, WriterEpoch}, timestamp::Timestamp};
use rtdb_shard::{
    ATTACH_TTL, Ask, CallKey, CommittedFrame, FrameBatch, GrantAsk, HomeEndpoint, HomeSide, MemoryShardDatabases, ShardDatabases,
    ShardFrame, in_memory_home, is_database_gone, is_definite, is_fenced, is_moved, is_stale, is_unsupported,
};
use rtdb_value::error::{Anomaly, Code};
use rtdb_wire::error_codec::{decode_anomaly, encode_anomaly};

use crate::{CallerRole, Dial, Duplex, GrpcHome, codec, errors, serve_connection};

struct Pipes {
    endpoint: Arc<HomeEndpoint>,
    role: CallerRole,
}

#[async_trait::async_trait]
impl Dial for Pipes {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (endpoint, role) = (Arc::clone(&self.endpoint), self.role);
        drop(tokio::spawn(async move { drop(serve_connection(endpoint, role, server).await) }));
        Ok(Box::new(client))
    }
}

fn endpoint() -> Arc<HomeEndpoint> {
    let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
    Arc::new(HomeEndpoint::new(home, Arc::new(MemoryShardDatabases::new()) as Arc<dyn ShardDatabases>))
}

fn client(endpoint: &Arc<HomeEndpoint>, role: CallerRole) -> GrpcHome { GrpcHome::new(Arc::new(Pipes { endpoint: Arc::clone(endpoint), role })) }

fn grant_ask(shard: u32) -> GrantAsk {
    GrantAsk {
        vector_seen: 0,
        shard: ShardId(shard), epoch: 9, home_epoch: WriterEpoch(1), globals_through: Version(0), applied_through: Version(0),
        asks: vec![Ask {
            floor: Timestamp(5), time: TimeReq::Hint { hint: 7, observed: 5 }, global: true,
            window: TimeWindow { not_before: Some(Timestamp(3)), before: Some(Timestamp(90)) },
        }],
    }
}

#[tokio::test]
async fn the_retired_grant_ask_tag_refuses_both_grant_requests_in_band() {
    use prost::Message;
    use rtdb_wire::{error::v1::{ErrorKind, OutcomeEffect}, shard::v1 as pb};
    use tonic::{Request, client::Grpc};
    use tonic_prost::ProstCodec;

    #[derive(Clone, PartialEq, Message)]
    struct RawGrantRequest {
        #[prost(message, optional, tag = "1")]
        key: Option<pb::Call>,
        #[prost(bytes = "vec", repeated, tag = "2")]
        asks: Vec<Vec<u8>>,
    }

    let ask = codec::grant_ask(&grant_ask(3));
    let key = pb::Call { id: 1, after: 1 };
    let current = pb::GrantRequest { key: Some(key.clone()), ask: Some(ask.clone()) };
    assert_eq!(codec::decode_grant_request::<pb::GrantRequest>(&current.encode_to_vec()).unwrap().unwrap(), current);

    let retired = RawGrantRequest { key: Some(key), asks: vec![ask.encode_to_vec(), vec![0x68, 0x51]] };
    let frame = retired.encode_to_vec();
    assert_eq!(pb::GrantRequest::decode(frame.as_slice()).unwrap(), current);
    let refusal = codec::decode_grant_request::<pb::GrantRequest>(&frame).unwrap().unwrap_err();
    assert_eq!(refusal.diagnostic_code(), errors::RETIRED_GRANT_ASK_FIELD.name);

    let mut grpc = Grpc::new(crate::ShardService::new(endpoint(), CallerRole::Shard(ShardId(3))));
    let grant = grpc.unary(
        Request::new(retired.clone()), http::uri::PathAndQuery::from_static(crate::paths::GRANT), ProstCodec::<_, pb::GrantReply>::default(),
    ).await.unwrap().into_inner();
    let batch = grpc.unary(
        Request::new(retired), http::uri::PathAndQuery::from_static(crate::paths::GRANT_BATCH), ProstCodec::<_, pb::GrantBatchReply>::default(),
    ).await.unwrap().into_inner();
    assert!(grant.granted.is_none() && grant.erase.is_none());
    assert!(batch.granted.is_none() && batch.mail.is_empty() && batch.lost_floor.is_none());
    for error in [grant.error.unwrap(), batch.error.unwrap()] {
        assert_eq!(error.kind(), ErrorKind::IncorrectInvalid);
        assert_eq!(error.diagnostics.unwrap().effect(), OutcomeEffect::NotApplied);
    }
}

#[test]
fn a_grant_ask_and_a_frame_batch_survive_the_wire() {
    let ask = grant_ask(3);
    assert_eq!(codec::grant_ask_from(&codec::grant_ask(&ask)).unwrap(), ask);

    let batch = FrameBatch {
        shard: ShardId(3), epoch: 2, home_epoch: WriterEpoch(1), released: vec![Version(8)],
        terms: rtdb_shard::AppendTerms { admit_before: Some(Timestamp(11)) },
        frames: vec![ShardFrame::record(Version(9), Record::Beacon)],
    };
    assert_eq!(codec::batch_from(&codec::batch(&batch).unwrap()).unwrap(), batch);
    // R87 X.19: a reserved slot's time crosses the wire, and an untimed frame stays untimed.
    let timed = FrameBatch {
        frames: vec![ShardFrame::record(Version(9), Record::Beacon).with_time(Some(Timestamp(207)))], ..batch.clone()
    };
    assert_eq!(codec::batch(&timed).unwrap().frames[0].time, Some(207));
    assert_eq!(codec::batch(&batch).unwrap().frames[0].time, None);
    assert_eq!(codec::batch_from(&codec::batch(&timed).unwrap()).unwrap(), timed);

    let frame = CommittedFrame::record(Version(9), logkeeper_contract::Lsn(4), Record::Beacon);
    assert_eq!(codec::committed_from(&codec::committed(&frame).unwrap()).unwrap(), frame);
}

#[test]
fn a_window_and_its_fit_survive_the_wire_and_an_open_one_adds_no_bytes() {
    let open = Ask { floor: Timestamp(5), time: TimeReq::Observed(5), global: false, window: TimeWindow::OPEN };
    let wire = codec::ask(&open);
    assert_eq!((wire.not_before, wire.before), (None, None), "an absent bound is not sent: N = 1 asks keep their bytes");
    assert_eq!(codec::ask_from(&wire).unwrap(), open);
    let granted = rtdb_shard::ShardGrant {
        version: Version(4), terminal: None, time: Ok(Timestamp(9)), fit: WindowFit::Late, commit_ts: Timestamp(9),
        witnessed_lo: Timestamp(8), shard: ShardId(1), epoch: 2, home_epoch: WriterEpoch(1),
        fence_enrollment: rtdb_shard::FenceGrant::Pending,
    };
    let reply = rtdb_shard::Granted { grants: vec![granted], globals: Vec::new(), stream: Vec::new(), erased_through: Some(Version(7)), vector: Some(rtdb_shard::GrantVector {
        home_epoch: WriterEpoch(3), from: 6, to: 8, top: Version(12),
        changed: std::collections::BTreeMap::from([(ShardId(1), Version(10))]),
        time_floor: Some(Timestamp(42)),
    }), holders: std::collections::BTreeMap::new() };
    let back = codec::granted_from(&codec::granted(&reply).unwrap()).unwrap();
    assert_eq!(back.grants[0].fit, WindowFit::Late);
    assert_eq!(back, reply);
    assert!(codec::granted(&reply).unwrap().grants[0].fence_enrollment.is_none());
    for fence_enrollment in [
        rtdb_shard::FenceGrant::FoldedAt(std::num::NonZeroU64::new(3).unwrap()),
        rtdb_shard::FenceGrant::Unavailable,
    ] {
        let granted = rtdb_shard::ShardGrant { fence_enrollment, ..granted };
        let changed = rtdb_shard::Granted { grants: vec![granted], ..reply.clone() };
        assert_eq!(codec::granted_from(&codec::granted(&changed).unwrap()).unwrap(), changed);
    }
    // SHARD-v2 §5.1 K9: a home that does not know its mark says nothing, and the shard reads its ledger again at the append.
    let unknown = rtdb_shard::Granted { erased_through: None, ..reply };
    assert_eq!(codec::granted(&unknown).unwrap().erased_through, None);
    assert_eq!(codec::granted_from(&codec::granted(&unknown).unwrap()).unwrap(), unknown);
}

#[test]
fn a_submit_answer_survives_the_wire() {
    let batch = FrameBatch {
        shard: ShardId(3), epoch: 2, home_epoch: WriterEpoch(1), released: Vec::new(),
        terms: rtdb_shard::AppendTerms { admit_before: None },
        frames: vec![ShardFrame::record(Version(9), Record::Beacon)],
    };
    let answer = rtdb_shard::SubmitAnswer { mail: vec![batch], lost_floor: Some(Version(7)) };
    assert_eq!(codec::submit_answer_from(&codec::submit_answer(&answer).unwrap()).unwrap(), answer);
    assert!(rtdb_shard::SubmitAnswer::default().admitted());
}

#[tokio::test]
async fn a_follower_marks_and_registers_over_the_wire() {
    let endpoint = endpoint();
    let home = client(&endpoint, CallerRole::Follower);
    assert!(home.mark(Version(0), Some([2; 32])).await.unwrap() >= Version(0));
    let registered = home.register(None).await.unwrap();
    assert_eq!(registered.ttl, ATTACH_TTL);
    assert_eq!(home.register(Some(registered.id)).await.unwrap().id, registered.id, "a renewal keeps the registration");
    assert!(home.completeness(ShardId(0), Version(0)).await.is_ok());
}

#[tokio::test]
async fn a_follower_may_not_grant_and_a_shard_may_not_speak_for_another() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    let refused = follower.grant(CallKey { id: 1, after: 1 }, grant_ask(1)).await.unwrap_err();
    assert_eq!(refused.kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    let refused = writer.owed(ShardId(2)).await.unwrap_err();
    assert_eq!(refused.kind, errors::FORBIDDEN.kind);
    assert!(writer.owed(ShardId(1)).await.is_ok());
}

#[tokio::test]
async fn only_the_shards_writer_can_register_its_trim_over_the_wire() {
    let endpoint = endpoint();
    let shard = ShardId(1);
    let follower = client(&endpoint, CallerRole::Follower);
    let other = client(&endpoint, CallerRole::Shard(ShardId(2)));
    for caller in [follower, other] {
        assert_eq!(caller.begin_trim(shard, 1, Version(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    }
}

/// A pool member that dials with no seat is a `CallerRole::Follower` (host `shard_front`): its read-lease calls and `CutTime` are
/// served, and nothing that writes, adopts, publishes or grants is (SHARD-v2 ix-interface 2). Unrun; the lease fixture is guessed,
/// so the lease calls are asserted not to be refused FORBIDDEN rather than to succeed.
#[tokio::test]
async fn an_unseated_member_as_a_follower_takes_leases_and_cannot_publish_or_grant() {
    use rtdb_shard::Report;
    let endpoint = endpoint();
    let member = client(&endpoint, CallerRole::Follower);
    let leased = member.take_read_lease(std::collections::BTreeSet::from([ShardId(0)]), Version(0)).await;
    if let Err(refused) = &leased { assert_ne!(refused.kind, errors::FORBIDDEN.kind, "a lease call is a follower's call"); }
    if let Err(refused) = member.renew_read_lease(1).await { assert_ne!(refused.kind, errors::FORBIDDEN.kind); }
    if let Err(refused) = member.release_read_lease(1).await { assert_ne!(refused.kind, errors::FORBIDDEN.kind); }
    if let Err(refused) = member.cut_time(Version(0)).await { assert_ne!(refused.kind, errors::FORBIDDEN.kind); }

    assert_eq!(member.publish_shard_root(ShardId(1), 1, published_root(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    assert_eq!(member.grant(CallKey { id: 2, after: 2 }, grant_ask(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    assert_eq!(member.grant_batch(CallKey { id: 3, after: 3 }, grant_ask(1), Vec::<Report>::new()).await.unwrap_err().kind, errors::FORBIDDEN.kind);
}

/// `rtdb.shard.v1.CertifyCut` (additive, R49): a follower's call is served, the cut that crosses the wire is the one home certifies, and
/// a shard writer, which has no read to certify for, is still allowed it as any read-side caller. Unrun; the fixture is home with no frame.
#[tokio::test]
async fn a_follower_certifies_a_cut_over_the_wire_and_gets_the_cut_home_certified() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    let over_the_wire = follower.certify_cut().await.unwrap();
    assert_eq!(over_the_wire, endpoint.certify_cut().await.unwrap(), "a repeat with no grant between certifies the same cut");
    let shard = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert_eq!(shard.certify_cut().await.unwrap(), over_the_wire);
}

#[tokio::test]
async fn handoff_trim_reads_only_the_calling_seat_s_handoff_evidence() {
    let endpoint = endpoint();
    let seat = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert!(!seat.handoff_trim_blocked(ShardId(1)).await.unwrap());
    assert_eq!(seat.handoff_trim_blocked(ShardId(2)).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.handoff_trim_blocked(ShardId(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);
}

#[tokio::test]
async fn a_refusal_of_home_keeps_its_kind_over_the_wire() {
    let endpoint = endpoint();
    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    let refused = writer.grant(CallKey { id: 1, after: 1 }, grant_ask(1)).await.unwrap_err();
    assert!(is_stale(&refused), "a grant under an epoch home does not hold is Stale, not a lost call");
}

#[test]
fn span_ask_round_trips_the_authenticated_ticket() {
    let ordinary = grant_ask(1);
    let span = rtdb_tx::transact::SpanGrant { principal: [42; 32], ticket: 2 };
    let ask = rtdb_shard::XactAsk {
        vector_seen: 0,
        shard: ordinary.shard, epoch: ordinary.epoch, home_epoch: ordinary.home_epoch,
        globals_through: ordinary.globals_through, applied_through: ordinary.applied_through,
        ask: ordinary.asks[0], joined: Vec::new(), transaction: [3; 32],
        participants: [ShardId::HOME, ShardId(1)].into(), guards: [ShardId(2)].into(), span: Some(span), scoped: None,
    };
    let mut wire = codec::xact_ask(&ask);
    assert_eq!(codec::xact_ask_from(&wire).unwrap(), ask);
    wire.span.as_mut().unwrap().ticket = 0;
    assert!(codec::xact_ask_from(&wire).is_err());
    wire.span = None;
    assert_eq!(codec::xact_ask_from(&wire).unwrap().span, None);
    assert_eq!(across_the_wire(rtdb_shard::SPAN_BUSY).code, rtdb_shard::SPAN_BUSY);
}

/// What the decoder rebuilds of an error that crossed a process: rtdb.error.v1 carries the kind alone.
fn across_the_wire(code: Code) -> Anomaly { decode_anomaly(&encode_anomaly(&Anomaly::from_code(code, "crossed"))) }

#[test]
fn a_decision_on_a_refusal_from_another_process_reads_its_kind_alone() {
    use rtdb_value::error::{ConflictKind, Kind};
    const SHARD_LATE: Code = Code::new("rtdb.shard/late", Kind::Conflict(ConflictKind::ShardLate));
    const SHARD_HOME_ONLY_ANCHOR_ELSEWHERE: Code =
        Code::new("rtdb.shard/home-only-anchor-elsewhere", Kind::Conflict(ConflictKind::ShardAnchorElsewhere));
    const SHARD_MOVED: Code = Code::new("rtdb.shard/moved", Kind::Conflict(ConflictKind::ShardMoved));
    let stale = across_the_wire(rtdb_shard::SHARD_STALE);
    assert!(is_stale(&stale) && is_definite(&stale) && !is_fenced(&stale));
    let late = across_the_wire(SHARD_LATE);
    assert!(is_definite(&late) && !is_stale(&late));
    let elsewhere = across_the_wire(SHARD_HOME_ONLY_ANCHOR_ELSEWHERE);
    assert!(is_definite(&elsewhere) && !is_stale(&elsewhere));
    // the log's fenced seat: the shard writer returns the mail to home
    let fenced = across_the_wire(rtdb_log::errors::WRITER_FENCED);
    assert!(is_fenced(&fenced) && !is_stale(&fenced));
    // a log that reads no stream back: home treats the lost copy as not landed
    let unsupported = across_the_wire(rtdb_shard::SHARD_UNSUPPORTED);
    assert!(is_unsupported(&unsupported) && !is_database_gone(&unsupported));
    // a database the log service no longer has: disposal has nothing left to do
    for code in [rtdb_log::errors::UNKNOWN_DATABASE, rtdb_log::errors::DATABASE_ENDED] {
        let gone = across_the_wire(code);
        assert!(is_database_gone(&gone) && !is_unsupported(&gone));
    }
    // a moved refusal keeps its own leaf across the wire and matches none of these (SHARD-v2 R4)
    let moved = across_the_wire(SHARD_MOVED);
    assert!(is_moved(&moved) && !is_stale(&moved) && !is_definite(&moved) && !is_fenced(&moved) && !is_unsupported(&moved) && !is_database_gone(&moved));
}

fn published_root(shard: u32) -> rtdb_shard::ShardRoot {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace};
    rtdb_shard::ShardRoot {
        shard: ShardId(shard),
        places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }, PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }],
        root: ObjectRef { name: ObjectName { space: ObjectSpace::from_bytes([5; 32]), seq: 9 }, digest: [7; 32] },
        frontier: Version(12),
        through: rtdb_value::coord::Lsn(4),
    }
}

/// `rtdb.shard.v1.PublishShardRoot` (additive): a root travels whole, and malformed bytes are refused, not defaulted.
#[test]
fn a_published_shard_root_survives_the_wire() {
    let root = published_root(3);
    assert_eq!(codec::shard_root_from(&codec::shard_root(&root)).unwrap(), root);
    let mut wire = codec::shard_root(&root);
    wire.root.as_mut().unwrap().digest.pop();
    assert_eq!(codec::shard_root_from(&wire).unwrap_err().kind, errors::MALFORMED.kind);
}

/// Only the writer of a shard publishes its root, and home refuses a root at an epoch its placement does not hold, `stale`,
/// in-band and definite.
#[tokio::test]
async fn only_a_shard_publishes_its_own_root_and_a_stale_epoch_is_refused() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.publish_shard_root(ShardId(1), 1, published_root(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert_eq!(writer.publish_shard_root(ShardId(2), 1, published_root(2)).await.unwrap_err().kind, errors::FORBIDDEN.kind,
        "a shard does not publish another's root");
    let refused = writer.publish_shard_root(ShardId(1), 1, published_root(1)).await.unwrap_err();
    assert!(is_stale(&refused), "home's placement seats no writer of shard 1 at epoch 1");
}

/// SHARD-v2 R40: a turn on an owner seated on another node is no longer refused unsupported. A shard writer reserves at home, the
/// turn durable in home's log; checks a submission against the book over the wire (home answers the rivals' footprints, never
/// the decision's rows, and the owner judges its candidate); and ends the turn when its attempt settles. A follower may do none of it.
/// (Unrun; the home fixture is guessed: an in-memory home takes its own lease before it reserves.)
#[tokio::test]
async fn a_remote_turn_is_reserved_checked_and_ended_over_the_wire() {
    use std::{collections::BTreeMap, num::{NonZeroU32, NonZeroU64}};
    use rtdb_index::section::IndexDelta;
    use rtdb_shard::{ReserveAsk, TurnAsk, reservation::{AfterConflict, Footprint, Requirement, Standing, Turn}};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, model::{Row, TableName, ValidTime}, reservation::{ChargingLimits, StockLimit}, submit::TableChanges};

    let endpoint = endpoint();
    endpoint.home().set_reservation_policy(rtdb_shard::reservation::ReservationLimitsSource::fixed(Some(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(1_000).unwrap(),
        holder: StockLimit { count: NonZeroU32::new(8).unwrap(), lease_micros: NonZeroU64::new(8_000).unwrap() },
        tier: StockLimit { count: NonZeroU32::new(8).unwrap(), lease_micros: NonZeroU64::new(8_000).unwrap() },
    })));
    endpoint.home().begin_prepare(ShardId(1), uuid::Uuid::from_u128(1), 16).unwrap().0.commit().await.unwrap();
    endpoint.home().ensure_lease().await.unwrap();
    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    let items = TableName::new("app", "items").unwrap();
    let early = Requirement::clauses(&[vec![[1; 32], [2; 32]], vec![[3; 32]]], Vec::as_slice).unwrap();
    let predicate = Predicate { table: items.clone(), places: [b"a".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None };
    let reserve = |footprint| ReserveAsk {
        conflict: AfterConflict::new([1; 16], [7; 32], 0, footprint), requirement: early.clone(), now: Timestamp(10), deadline: Timestamp(500),
    };
    let grant = writer.reserve(reserve(Ok(vec![Footprint::Predicate(predicate)]))).await.unwrap();
    assert_eq!(grant.ticket.database(), [1; 16]);
    assert_eq!(endpoint.home().live_turns(), vec![grant.ticket.sequence()], "the turn is in home's book");

    let row = |place: &[u8]| Row {
        id: b"k".to_vec(), place: place.to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None, columns: Default::default(),
    };
    let changing = |place: &[u8]| BTreeMap::from([(items.clone(), TableChanges { images: vec![(Version(9), row(place))], wholesale: None, expiring: Vec::new() })]);
    let (delta, turn) = (IndexDelta::new(), Turn { attempt: None, standing: Standing::new(&[[[2; 32]], [[3; 32]]], |set| set).unwrap() });
    let ask = |changes| TurnAsk { database: [1; 16], principal: [8; 32], turn: &turn, now: Timestamp(20), changes, delta: &delta };
    let (at_a, at_b) = (changing(b"a"), changing(b"b"));
    assert_eq!(writer.order_turn(ask(&at_a)).await.unwrap().defer, Some(Timestamp(500)), "a decision that changes the turn's footprint yields, judged by its owner");
    assert_eq!(writer.order_turn(ask(&at_b)).await.unwrap().defer, None, "one that changes nothing the turn holds goes on");

    let holder = Turn { attempt: Some(grant.ticket.clone()), standing: Default::default() };
    let own = writer.order_turn(TurnAsk { database: [1; 16], principal: [7; 32], turn: &holder, now: Timestamp(21), changes: &at_a, delta: &delta }).await.unwrap();
    assert_eq!(own.turn, Some(grant.ticket.sequence()), "the holder's ticket is admitted over the wire");
    let stranger = TurnAsk { database: [1; 16], principal: [9; 32], turn: &holder, now: Timestamp(21), changes: &at_a, delta: &delta };
    assert_eq!(writer.order_turn(stranger).await.unwrap_err().kind, rtdb_tx::errors::RESERVATION_INVALID.kind, "another principal's claim is refused in-band");

    writer.finish_turn(&grant.ticket).await.unwrap();
    assert!(endpoint.home().live_turns().is_empty(), "the settled attempt's turn ended at home");
    assert_eq!(writer.order_turn(ask(&at_a)).await.unwrap().defer, None, "nothing yields to a turn that ended");

    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.reserve(reserve(Err(rtdb_shard::reservation::Refusal::EmptyFootprint))).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    assert_eq!(writer.reserve(reserve(Err(rtdb_shard::reservation::Refusal::EmptyFootprint))).await.unwrap_err().kind, rtdb_tx::errors::RESERVATION_FOOTPRINT.kind,
        "a refusal home gives travels in-band with its kind");
}

/// SHARD-v2 R40: a redemption crosses the wire as the `Reserve` verb that carries the deciding identity. Home consumes the identity
/// in its record: the first redemption of a conflict is granted, the same attempt of the same caller asking again (a lost reply),
/// from this shard or another, gets the original grant, a different caller of the identity is refused in-band with
/// a conflict, and a different conflict is its own grant. (Unrun; fixture as the turn test above.)
#[tokio::test]
async fn a_remote_redemption_is_single_use_over_the_wire() {
    use std::num::{NonZeroU32, NonZeroU64};
    use rtdb_shard::{ReserveAsk, reservation::{AfterConflict, Requirement, ConflictId, Footprint}};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ChargingLimits, StockLimit}};

    let endpoint = endpoint();
    endpoint.home().set_reservation_policy(rtdb_shard::reservation::ReservationLimitsSource::fixed(Some(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(1_000).unwrap(),
        holder: StockLimit { count: NonZeroU32::new(8).unwrap(), lease_micros: NonZeroU64::new(8_000).unwrap() },
        tier: StockLimit { count: NonZeroU32::new(8).unwrap(), lease_micros: NonZeroU64::new(8_000).unwrap() },
    })));
    endpoint.home().begin_prepare(ShardId(1), uuid::Uuid::from_u128(1), 16).unwrap().0.commit().await.unwrap();
    endpoint.home().ensure_lease().await.unwrap();
    let (one, two) = (client(&endpoint, CallerRole::Shard(ShardId(1))), client(&endpoint, CallerRole::Shard(ShardId(2))));
    let predicate = Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    let redeem = |attempt: u8| ReserveAsk {
        conflict: AfterConflict::new([1; 16], [7; 32], 0, Ok(vec![Footprint::Predicate(predicate.clone())]))
            .redeeming(ConflictId { predecessor: 0, attempt: [attempt; 32] }),
        requirement: Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), now: Timestamp(10), deadline: Timestamp(500),
    };
    let granted = one.reserve(redeem(7)).await.unwrap();
    assert_eq!(endpoint.home().live_turns(), vec![granted.ticket.sequence()], "the redemption is a turn of home's book");
    for caller in [&one, &two] {
        let again = caller.reserve(redeem(7)).await.unwrap();
        assert_eq!(again.ticket.sequence(), granted.ticket.sequence(), "the same attempt replays its original grant over the wire");
    }
    let mut stranger = redeem(7);
    stranger.conflict = AfterConflict::new([1; 16], [8; 32], 0, Ok(vec![Footprint::Predicate(predicate.clone())]))
        .redeeming(ConflictId { predecessor: 0, attempt: [7; 32] });
    let refused = one.reserve(stranger).await.unwrap_err();
    assert_eq!(refused.kind, rtdb_tx::errors::RESERVATION_REDEEMED.kind, "a different caller of the identity is refused in-band");
    assert_eq!(endpoint.home().live_turns(), vec![granted.ticket.sequence()], "a replay or a refusal issues no turn");
    let new_attempt = one.reserve(redeem(8)).await.unwrap_err();
    assert_eq!(new_attempt.kind, rtdb_tx::errors::RESERVATION_REDEEMED.kind, "the same caller with a different attempt is refused");
    let mut other_caller = redeem(8);
    other_caller.conflict = AfterConflict::new([1; 16], [8; 32], 0, Ok(vec![Footprint::Predicate(predicate.clone())]))
        .redeeming(ConflictId { predecessor: 0, attempt: [8; 32] });
    let other = one.reserve(other_caller).await.unwrap();
    assert!(other.ticket.sequence() > granted.ticket.sequence());
}

/// SHARD-v2 R40: the deciding identity survives the codec as an additive pair, and one half alone is malformed. (Unrun.)
#[test]
fn a_redemption_identity_survives_the_wire() {
    use rtdb_shard::{ReserveAsk, reservation::{AfterConflict, Requirement, ConflictId, Footprint}};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName};

    let predicate = Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    let ask = ReserveAsk {
        conflict: AfterConflict::new([1; 16], [2; 32], 3, Ok(vec![Footprint::Predicate(predicate)])).redeeming(ConflictId { predecessor: 42, attempt: [9; 32] }),
        requirement: Requirement::clauses(&[[[4; 32]]], |set| set).unwrap(), now: Timestamp(5), deadline: Timestamp(6),
    };
    let wire = codec::reserve_request(&ask).unwrap();
    assert_eq!((wire.predecessor, wire.attempt.clone()), (Some(42), Some(vec![9; 32])));
    assert_eq!(codec::reserve_ask(&wire).unwrap().conflict.deciding(), Some(ConflictId { predecessor: 42, attempt: [9; 32] }));
    let plain = codec::reserve_request(&ReserveAsk { conflict: AfterConflict::new([1; 16], [2; 32], 3, Err(rtdb_shard::reservation::Refusal::EmptyFootprint)), ..ask }).unwrap();
    assert_eq!((plain.predecessor, plain.attempt.clone()), (None, None), "a plain ask names no identity");
    assert_eq!(codec::reserve_ask(&plain).unwrap().conflict.deciding(), None);
    let half = rtdb_wire::shard::v1::ReserveRequest { attempt: None, ..wire };
    assert!(codec::reserve_ask(&half).is_err(), "an identity names its predecessor and its attempt together");
}

/// SHARD-v2 R40: the reserve and turn messages survive the codec: a footprint as its canonical bytes, a refusal as its number, a turn
/// as its ticket and classes, and a check as its rivals. (Unrun.)
#[test]
fn a_reservation_and_a_turn_check_survive_the_wire() {
    use rtdb_shard::{ReserveAsk, TurnCheckAsk, reservation::{AfterConflict, Check, Requirement, Standing, Footprint, Refusal, Rival, Ticket, Turn}};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName};

    let predicate = Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    let held = ReserveAsk {
        conflict: AfterConflict::new([1; 16], [2; 32], 3, Ok(vec![Footprint::Predicate(predicate.clone())])), requirement: Requirement::clauses(&[[[4; 32]]], |set| set).unwrap(),
        now: Timestamp(5), deadline: Timestamp(6),
    };
    let back = codec::reserve_ask(&codec::reserve_request(&held).unwrap()).unwrap();
    assert_eq!((back.conflict.database(), back.conflict.principal(), back.conflict.incarnation()), ([1; 16], [2; 32], 3));
    assert_eq!(back.conflict.footprint().unwrap()[0].predicate(), &predicate);
    assert_eq!((back.requirement, back.now, back.deadline), (Requirement::clauses(&[[[4; 32]]], |set| set).unwrap(), Timestamp(5), Timestamp(6)));
    let refused = ReserveAsk { conflict: AfterConflict::new([1; 16], [2; 32], 3, Err(Refusal::EmptyFootprint)), ..held };
    assert_eq!(codec::reserve_ask(&codec::reserve_request(&refused).unwrap()).unwrap().conflict.footprint().unwrap_err(), Refusal::EmptyFootprint);

    let turn = Turn { attempt: Some(Ticket::new([1; 16], 9, Timestamp(77))), standing: Standing::new(&[[[4; 32]], [[5; 32]]], |set| set).unwrap() };
    let ask = TurnCheckAsk { database: [1; 16], principal: [2; 32], turn: &turn, now: Timestamp(8) };
    let (database, principal, decoded, now) = codec::check_ask_from(&codec::check_request(&ask)).unwrap();
    assert_eq!((database, principal, decoded, now), ([1; 16], [2; 32], turn.clone(), Timestamp(8)));
    let check = Check { turn: Some(9), lapse: Some(Timestamp(77)), rivals: vec![Rival { sequence: 3, lapse: Timestamp(50), footprint: vec![Footprint::Predicate(predicate)] }] };
    let back = codec::check_from(&codec::check_reply(&check).unwrap()).unwrap();
    assert_eq!((back.turn, back.lapse, back.rivals.len(), back.rivals[0].sequence), (Some(9), Some(Timestamp(77)), 1, 3));
}

/// `rtdb.shard.v1.StagingWork` and `StagingDone` (additive, SHARD-v2 R37): an edit travels as its digest and its history entry, and
/// a malformed digest is refused, not defaulted. (Unrun; a guessed fixture: the empty root edited to itself is a valid wire edit,
/// which the mail never applies.)
#[test]
fn a_staging_edit_survives_the_wire() {
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    let edit = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: StagingRoot::EMPTY };
    let work = rtdb_shard::StagingWork::of(&edit, None).unwrap();
    let wire = codec::staging_edit(&work).unwrap();
    assert_eq!(codec::staging_edit_from(&wire).unwrap(), work);
    assert_eq!(codec::staging_ids_from(&codec::staging_ids(&[work.id])).unwrap(), vec![work.id]);
    let mut short = wire;
    short.id.pop();
    assert_eq!(codec::staging_edit_from(&short).unwrap_err().kind, errors::MALFORMED.kind);
}

/// `rtdb.shard.v1.StagingEdit.lease_cutoff_micros` (additive, SHARD-v2 R71): a lease-bearing edit carries its strict cutoff, an edit
/// without a lease carries none and keeps the id it always had, and the cutoff is part of the delivery's name. (Unrun.)
#[test]
fn a_staging_edit_carries_its_lease_cutoff_over_the_wire() {
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    use rtdb_value::timestamp::Timestamp;
    let edit = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: StagingRoot::EMPTY };
    let bare = rtdb_shard::StagingWork::of(&edit, None).unwrap();
    let leased = rtdb_shard::StagingWork::of(&edit, Some(Timestamp(7_000))).unwrap();
    assert_ne!(bare.id, leased.id, "the cutoff names the delivery");
    assert_eq!(codec::staging_edit(&bare).unwrap().lease_cutoff_micros, None);
    let wire = codec::staging_edit(&leased).unwrap();
    assert_eq!(wire.lease_cutoff_micros, Some(7_000));
    assert_eq!(codec::staging_edit_from(&wire).unwrap(), leased);
}

/// Only the writer of a shard pulls and acknowledges the staging edits home owes it, and home refuses a seat at an epoch its
/// placement does not hold, `stale`, in-band and definite.
#[tokio::test]
async fn only_a_shard_pulls_its_own_staging_edits_and_a_stale_epoch_is_refused() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.staging_work(ShardId(1), 1).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    assert_eq!(follower.staging_done(ShardId(1), 1, Vec::new()).await.unwrap_err().kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert_eq!(writer.staging_work(ShardId(2), 1).await.unwrap_err().kind, errors::FORBIDDEN.kind, "a shard pulls no other's edits");
    let refused = writer.staging_work(ShardId(1), 1).await.unwrap_err();
    assert!(is_stale(&refused), "home's placement seats no writer of shard 1 at epoch 1");
    assert!(is_stale(&writer.staging_done(ShardId(1), 1, Vec::new()).await.unwrap_err()));
}

/// `rtdb.shard.v1.FloorWork` and `FloorDone` (additive, R76): the whole set of named holds travels as its stamp and one history
/// entry per hold, round-tripping exactly, and an entry that carries no `HistoryPin` is refused, not skipped. (Unrun; a guessed
/// fixture: a feed hold from cursor 7 recorded at 9.)
#[test]
fn the_named_floors_survive_the_wire() {
    use rtdb_fold_persisted::sections::HistoryPin;
    let floors = rtdb_shard::NamedFloors {
        through: rtdb_value::coord::Version(12),
        floors: vec![HistoryPin {
            name: "feed".into(), time: 70, expires: 1_000, after: Some(rtdb_value::coord::Version(7)),
            original_at: Some(rtdb_value::coord::Version(9)), cursor_started: None,
        }],
    };
    let wire = codec::named_floors(&floors).unwrap();
    assert_eq!(codec::named_floors_from(&wire).unwrap(), floors);
    assert_eq!(codec::named_floors_from(&codec::named_floors(&rtdb_shard::NamedFloors::none()).unwrap()).unwrap().floors, Vec::new());
    let mut foreign = wire;
    foreign.floors = vec![codec::staging_edit(&rtdb_shard::StagingWork::of(&rtdb_fold_persisted::history::StagingRootEdit {
        predecessor: rtdb_fold_persisted::history::StagingRoot::EMPTY, next: rtdb_fold_persisted::history::StagingRoot::EMPTY,
    }, None).unwrap()).unwrap().sections];
    assert_eq!(codec::named_floors_from(&foreign).unwrap_err().kind, errors::MALFORMED.kind);
}

/// Only the writer of a shard pulls and acknowledges the named floors home owes it, and home refuses a seat at an epoch its placement
/// does not hold, `stale`, in-band and definite.
#[tokio::test]
async fn only_a_shard_pulls_its_own_named_floors_and_a_stale_epoch_is_refused() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.floor_work(ShardId(1), 1).await.unwrap_err().kind, errors::FORBIDDEN.kind);
    assert_eq!(follower.floor_done(ShardId(1), 1, rtdb_value::coord::Version(1)).await.unwrap_err().kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert_eq!(writer.floor_work(ShardId(2), 1).await.unwrap_err().kind, errors::FORBIDDEN.kind, "a shard pulls no other's floors");
    assert!(is_stale(&writer.floor_work(ShardId(1), 1).await.unwrap_err()), "home's placement seats no writer of shard 1 at epoch 1");
    assert!(is_stale(&writer.floor_done(ShardId(1), 1, rtdb_value::coord::Version(1)).await.unwrap_err()));
}

/// `rtdb.shard.v1.FlushWork` (additive, SHARD-v2 R60 S3): only the writer of a shard pulls the flush home owes it, and home refuses
/// a seat at an epoch its placement does not hold, `stale`, in-band and definite. The publication of the root is the answer, so
/// there is no `FlushDone`. (Unrun.)
#[tokio::test]
async fn only_a_shard_pulls_its_own_flush_and_a_stale_epoch_is_refused() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    assert_eq!(follower.flush_work(ShardId(1), 1, None).await.unwrap_err().kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    assert_eq!(writer.flush_work(ShardId(2), 1, None).await.unwrap_err().kind, errors::FORBIDDEN.kind, "a shard pulls no other's flush");
    assert!(is_stale(&writer.flush_work(ShardId(1), 1, None).await.unwrap_err()), "home's placement seats no writer of shard 1 at epoch 1");
}

#[test]
fn scoped_erase_soft_turn_messages_round_trip() {
    use rtdb_shard::{AskEraseTurn, AwaitEraseTurn, ErasePlan, EraseTicket, EraseTurn, EraseTurnAnswer};
    use rtdb_value::{id::Place, unit_digest::{UnitAnchorKey, UnitDigest}};

    let run = ErasePlan { coordinator: ShardId(2), plan: [3; 32] };
    let ticket = EraseTicket { home_epoch: WriterEpoch(11), seq: 9 };
    let ask = AskEraseTurn {
        run, coordinator_epoch: 4, home_epoch: ticket.home_epoch,
        units: vec![UnitAnchorKey::from_parts(34, UnitDigest([2; 32]))],
        places_hint: [Place::Home, Place::At([1, 2, 3, 4])].into(), participants: [ShardId(1), ShardId(2)].into(), holds: true,
    };
    assert_eq!(codec::ask_erase_turn_from(codec::ask_erase_turn(None, ask.clone())).unwrap(), ask, "HOLD(lineage) travels (§2.10-H.15.3)");
    let watch = AwaitEraseTurn { run, coordinator_epoch: 4, ticket, k_seen: Some(3) };
    assert_eq!(codec::await_erase_turn_from(codec::await_erase_turn(watch)).unwrap(), watch);
    for answer in [
        EraseTurnAnswer::Turn(EraseTurn { ticket, k: 3 }), EraseTurnAnswer::Parked(ticket),
        EraseTurnAnswer::Granted(ticket), EraseTurnAnswer::AskAgain,
    ] {
        assert_eq!(codec::erase_turn_answer_from(codec::erase_turn_answer(answer)).unwrap(), answer);
    }
}

#[test]
fn scoped_erase_refreeze_reply_preserves_plain_joined_grants() {
    use rtdb_shard::{EraseDeferred, EraseGrant, EraseTicket, EraseTurn, Granted};

    let turn = EraseTurn { ticket: EraseTicket { home_epoch: WriterEpoch(8), seq: 4 }, k: 3 };
    let reply = EraseGrant::Deferred {
        disposition: EraseDeferred::Refreeze(turn),
        joined: Granted { grants: Vec::new(), globals: Vec::new(), stream: Vec::new(), erased_through: Some(Version(17)), vector: None, holders: std::collections::BTreeMap::new() },
    };
    assert_eq!(codec::erase_grant_from(codec::erase_grant(Some(reply.clone())).unwrap()).unwrap(), Some(reply));
}

/// R87 X.37.1: a framed decision's reply carries each holder's reserved slots from Home's take to the coordinator, and a
/// reply naming slots that do not lie around its decision, its own decider, a holder twice, or no framed decision is malformed.
#[test]
fn a_framed_grant_carries_its_holders_slots_over_the_wire() {
    use rtdb_format::log_record::shard::HolderSlots;
    let decision = rtdb_shard::ShardGrant {
        version: Version(10), terminal: Some(Version(11)), time: Ok(Timestamp(9)), fit: WindowFit::Inside, commit_ts: Timestamp(9),
        witnessed_lo: Timestamp(8), shard: ShardId(1), epoch: 2, home_epoch: WriterEpoch(1),
        fence_enrollment: rtdb_shard::FenceGrant::Pending,
    };
    let slots = HolderSlots { held_at: Version(9), terminal_at: Version(12) };
    let reply = rtdb_shard::Granted {
        grants: vec![decision], globals: Vec::new(), stream: Vec::new(), erased_through: None, vector: None,
        holders: std::collections::BTreeMap::from([(ShardId(2), slots), (ShardId::HOME, HolderSlots { held_at: Version(8), terminal_at: Version(13) })]),
    };
    assert_eq!(codec::granted_from(&codec::granted(&reply).unwrap()).unwrap(), reply);

    let malformed = |holders: Vec<(ShardId, HolderSlots)>, grants: Vec<rtdb_shard::ShardGrant>| {
        let mut wire = codec::granted(&rtdb_shard::Granted { grants, holders: Default::default(), ..reply.clone() }).unwrap();
        wire.holders = holders.into_iter().map(|(shard, slots)| rtdb_wire::shard::v1::XactHolderSlots {
            shard: shard.0, held_at: slots.held_at.0, terminal_at: slots.terminal_at.0,
        }).collect();
        codec::granted_from(&wire).unwrap_err().code
    };
    let below = HolderSlots { held_at: Version(9), terminal_at: Version(11) };
    let zero = HolderSlots { held_at: Version(0), terminal_at: Version(12) };
    for holders in [vec![(ShardId(2), below)], vec![(ShardId(2), zero)], vec![(ShardId(1), slots)], vec![(ShardId(2), slots), (ShardId(2), slots)]] {
        assert_eq!(malformed(holders, vec![decision]), crate::errors::MALFORMED);
    }
    let plain = rtdb_shard::ShardGrant { terminal: None, ..decision };
    assert_eq!(malformed(vec![(ShardId(2), slots)], vec![plain]), crate::errors::MALFORMED);
    assert_eq!(malformed(vec![(ShardId(2), slots)], Vec::new()), crate::errors::MALFORMED);
}

/// R87 X.37.5: a coordinator's undecided grants, its V9′ answer, survive the wire; a listing that names the coordinator as a
/// holder, a holder twice, a decision twice, or slots not around the decision is malformed.
#[test]
fn a_coordinators_undecided_grants_survive_the_wire() {
    use rtdb_format::log_record::shard::HolderSlots;
    let coordinator = ShardId(1);
    let slots = HolderSlots { held_at: Version(9), terminal_at: Version(12) };
    let grants = vec![rtdb_shard::UndecidedGrant { v: Version(10), holders: std::collections::BTreeMap::from([(ShardId(2), slots)]) }];
    assert_eq!(codec::undecided_grants_from(&codec::undecided_grants_to(coordinator, &grants)).unwrap(), (coordinator, grants.clone()));

    let wire = codec::undecided_grants_to(coordinator, &grants);
    let mut doubled = wire.clone();
    doubled.grants.push(doubled.grants[0].clone());
    let mut twice = wire.clone();
    let holders = &mut twice.grants[0].holders;
    holders.push(holders[0].clone());
    let mut itself = wire.clone();
    itself.grants[0].holders[0].shard = coordinator.0;
    let mut outside = wire;
    outside.grants[0].holders[0].terminal_at = 11;
    for malformed in [doubled, twice, itself, outside] {
        assert_eq!(codec::undecided_grants_from(&malformed).unwrap_err().code, crate::errors::MALFORMED);
    }
}
