//! The remote shard port (SHARD-v2 R4, §3): an own-log port whose home is behind the network seam, [`HomeEndpoint`] under
//! [`Resending`] over a [`LossyHome`] that loses the replies a test plans. Every call must be safe under a lost reply:
//! grants keyed by call, copies keyed by version, holds keyed by shard, registrations leases.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::{CopyKind, Share, ShareKind, XactOutcome};
use uuid::Uuid;

use super::*;
use crate::{CallKey, DropReplies, HomeEndpoint, HomeSide, LossyHome, RemoteShardPort, Report, Resending};

const TRANSACTION: [u8; 32] = [9; 32];

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x8_0000 + u128::from(shard)) }

/// The attempts a test port gives a call whose reply is lost.
const ATTEMPTS: usize = 3;

struct Remote {
    database: Database,
    databases: Arc<MemoryShardDatabases>,
    endpoint: Arc<HomeEndpoint>,
    plan: Arc<DropReplies>,
    ports: BTreeMap<ShardId, Arc<OwnLogPort>>,
}

impl Remote {
    /// The home a remote shard sees: the endpoint, its replies lost as planned, its lost calls repeated.
    fn home_side(&self) -> Arc<dyn HomeSide> {
        let lossy = LossyHome::new(Arc::clone(&self.endpoint) as Arc<dyn HomeSide>, Arc::clone(&self.plan));
        Arc::new(Resending::new(lossy, ATTEMPTS))
    }
}

/// A database whose shards `1..shards` own one quarter each from `0x40` and write their own log, each through a port
/// whose home is across the seam.
async fn staged_remote(shards: u32) -> Remote {
    staged_remote_over(shards, Arc::new(MemoryShardDatabases::new())).await
}

async fn staged_remote_over(shards: u32, databases: Arc<MemoryShardDatabases>) -> Remote {
    let database = Database::new();
    let endpoint = Arc::new(HomeEndpoint::new(Arc::clone(&database.home), Arc::clone(&databases) as Arc<dyn ShardDatabases>));
    let plan = DropReplies::new();
    let mut remote = Remote { database, databases, endpoint, plan, ports: BTreeMap::new() };
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        remote.database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        // Home creates the shard's database; the shard's node then takes its seat over and speaks to home across the seam.
        crate::multi::own::own_log::stream_to_own(
            &remote.database.home, ShardId(shard), Arc::clone(&remote.databases) as Arc<dyn ShardDatabases>, database_of(shard), 16, None,
        ).await.unwrap();
        let log = remote.databases.take_over(database_of(shard)).await.unwrap();
        let port = OwnLogPort::over(
            ShardId(shard), remote.home_side(), Arc::clone(&remote.databases) as Arc<dyn ShardDatabases>, database_of(shard), log,
        ).await.unwrap();
        remote.ports.insert(ShardId(shard), Arc::new(port));
    }
    remote
}

fn own_records(databases: &MemoryShardDatabases, shard: u32) -> Vec<(Version, Record)> {
    databases.frames(database_of(shard)).unwrap().into_iter()
        .filter(|(_, frame)| frame.sections.is_empty())
        .map(|(lsn, frame)| (frame.version(lsn).unwrap(), frame.record)).collect()
}

fn xact_ask(coordinator: ShardId, participants: BTreeSet<ShardId>) -> XactAsk {
    XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants,
        scoped: None,
    }
}

/// The committed `Xact` of the reply `granted`: the coordinator's is its Coordinator share, every other participant's a
/// Holder at the slots Home's take reserved for it and the reply carries (R87 X.37.1).
fn committed_xact(granted: &crate::Granted, coordinator: ShardId, participants: &BTreeSet<ShardId>) -> Record {
    let v = granted.grants[0].version;
    Record::Shard(ShardRecord::Xact {
        v: v.0, transaction: TRANSACTION, coordinator, outcome: XactOutcome::Commit,
        writes: participants.iter().map(|&shard| Share {
            kind: if shard == coordinator {
                ShareKind::Coordinator
            } else {
                ShareKind::Holder(*granted.holders.get(&shard).expect("Home's take reserved slots for every holder"))
            },
            hold: None, shard, payload: vec![1, 2], sections: Vec::new(),
        }).collect(),
        scoped: None,
    })
}

/// A shard writer's transaction through a remote port lands in its own log, and home takes it as complete.
#[tokio::test]
async fn a_shard_writes_its_own_log_through_a_port_whose_home_is_remote() {
    let remote = staged_remote(2).await;
    let mut one = remote.database.writer_on(ShardId(1), 1, Arc::clone(&remote.ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    let receipt = one.transact(&[delete(b"a", ONE)]).await;
    let v = Version(version(&receipt[0]));
    assert!(remote.databases.frames(database_of(1)).unwrap().into_iter()
        .any(|(lsn, frame)| frame.version(lsn).unwrap() == v && crate::owner::writer::holds_transaction(&frame.sections)));
    assert!(remote.database.home.completeness(ShardId(1), v).await.unwrap());
    assert_eq!(remote.database.home.stream_head(ShardId(1)), Some(v));
}

/// The cross-shard commit of `a_cross_shard_transaction_commits_across_separate_logs`, over the remote port.
#[tokio::test]
async fn a_cross_shard_transaction_commits_over_the_remote_port() {
    let remote = staged_remote(3).await;
    let coordinator = ShardId(1);
    let port = &remote.ports[&coordinator];
    let mut participants = BTreeSet::from([ShardId::HOME]);
    participants.extend(remote.ports.keys().copied());
    let granted = port.grant_xact(xact_ask(coordinator, participants.clone())).await.unwrap();
    let grant = granted.grants[0];
    let v = grant.version;
    for (shard, other) in remote.ports.iter().filter(|(shard, _)| **shard != coordinator) {
        other.forwarded(*shard, Version(0), Version(0)).await.unwrap();
    }
    port.xact_ready(v).await.unwrap();
    port.submit(FrameBatch {
        terms: Default::default(), shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), committed_xact(&granted, coordinator, &participants))],
    }).await.unwrap().unwrap();
    assert_eq!(port.xact_end(v).await.unwrap(), XactEnd::Commit);
    for (shard, each) in remote.ports.iter().filter(|(shard, _)| **shard != coordinator) {
        each.forwarded(*shard, Version(0), Version(0)).await.unwrap();
        assert!(own_records(&remote.databases, shard.0).iter()
            .any(|(_, record)| matches!(record, Record::Shard(ShardRecord::Copy { v: named, kind: CopyKind::Xact { .. } }) if *named == v.0)),
            "shard {} copies the transaction in its own log", shard.0);
    }
    for shard in participants {
        assert!(remote.database.home.completeness(shard, v).await.unwrap());
    }
}

/// A grant whose reply is lost is answered again from home's memo under its key: home made one grant, not two.
#[tokio::test]
async fn a_lost_reply_to_a_grant_is_answered_again_and_takes_no_second_version() {
    let remote = staged_remote(2).await;
    let port = &remote.ports[&ShardId(1)];
    remote.plan.drop_next("grant_batch", 1);
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    assert_eq!(remote.plan.calls("grant_batch"), 2, "the call was repeated once");
    // The key the port used, whatever number it counted to: it answers the grant the port was handed, whoever asks.
    let keys = remote.plan.keys();
    assert_eq!(keys.len(), 2, "the call and its repeat");
    assert_eq!(keys[0], keys[1], "a repeat carries the key of the call");
    let key = keys[0];
    let again = remote.endpoint.grant(key, ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    assert_eq!(again.unwrap().grants, granted.grants, "the same key answers the same grant");
    let fresh = CallKey { id: key.id + 1, after: key.id + 1 };
    let next = remote.endpoint.grant(fresh, ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().unwrap();
    assert!(next.grants[0].version > granted.grants[0].version, "a new key is a new grant");
}

/// Two calls of one key return one grant even when the first still runs: no version is taken twice.
#[tokio::test]
async fn a_grant_called_twice_with_one_key_is_one_grant() {
    let remote = staged_remote(2).await;
    let key = CallKey { id: 40, after: 40 };
    let (first, second) = tokio::join!(
        remote.endpoint.grant(key, ask(ShardId(1), 1, HOME_EPOCH)),
        remote.endpoint.grant(key, ask(ShardId(1), 1, HOME_EPOCH)),
    );
    assert_eq!(first.unwrap(), second.unwrap());
}

/// A hold acknowledged twice, and an acknowledgement whose reply is lost, acknowledge it once: the coordinator's wait
/// ends and no participant is held a second time.
#[tokio::test]
async fn a_hold_acknowledged_twice_is_acknowledged_once() {
    let remote = staged_remote(3).await;
    let (coordinator, participant) = (ShardId(1), ShardId(2));
    let participants = BTreeSet::from([ShardId::HOME, coordinator, participant]);
    let v = remote.ports[&coordinator].grant_xact(xact_ask(coordinator, participants)).await.unwrap().grants[0].version;

    remote.plan.drop_next("ack_holds", 1);
    remote.ports[&participant].forwarded(participant, Version(0), Version(0)).await.unwrap();
    assert!(remote.plan.calls("ack_holds") >= 2, "the lost acknowledgement was repeated");
    assert!(!remote.endpoint.ack_holds(participant).await.unwrap(), "no hold is left to acknowledge a second time");
    remote.ports[&coordinator].xact_ready(v).await.unwrap();
}

/// A decision the coordinator appended reaches a participant as its copy, once, however often home hands the mail and
/// however often the participant reports it.
#[tokio::test]
async fn a_decision_delivered_twice_lands_one_copy() {
    let remote = staged_remote(3).await;
    let (coordinator, participant) = (ShardId(1), ShardId(2));
    let participants = BTreeSet::from([ShardId::HOME, coordinator, participant]);
    let port = &remote.ports[&coordinator];
    let granted = port.grant_xact(xact_ask(coordinator, participants.clone())).await.unwrap();
    let grant = granted.grants[0];
    let v = grant.version;
    remote.ports[&participant].forwarded(participant, Version(0), Version(0)).await.unwrap();
    port.xact_ready(v).await.unwrap();
    port.submit(FrameBatch {
        terms: Default::default(), shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), committed_xact(&granted, coordinator, &participants))],
    }).await.unwrap().unwrap();

    // Home hands the mail twice before the participant's port takes it: the batch is pending until a report settles it.
    let first = remote.endpoint.mail(participant).await.unwrap();
    let second = remote.endpoint.mail(participant).await.unwrap();
    assert!(!first.is_empty(), "home owes the participant its copy");
    assert_eq!(first, second, "an unsettled batch is handed again");

    // The participant's port loses the reply of its own mail call and of its report.
    remote.plan.drop_next("mail", 1);
    remote.plan.drop_next("landed", 1);
    remote.ports[&participant].forwarded(participant, Version(0), Version(0)).await.unwrap();
    remote.ports[&participant].forwarded(participant, Version(0), Version(0)).await.unwrap();
    let copies = own_records(&remote.databases, participant.0).iter()
        .filter(|(_, record)| matches!(record, Record::Shard(ShardRecord::Copy { v: named, .. }) if *named == v.0)).count();
    assert_eq!(copies, 1, "the copy is keyed by v: it lands once");
    assert!(remote.endpoint.mail(participant).await.unwrap().is_empty(), "the report settled the batch");
    // A report repeated after it settled is a no-op.
    let landed: Vec<CommittedFrame> = remote.databases.frames(database_of(participant.0)).unwrap().into_iter()
        .filter(|(_, frame)| matches!(&frame.record, Record::Shard(ShardRecord::Copy { .. })))
        .map(|(lsn, frame)| CommittedFrame::record(frame.version(lsn).unwrap(), lsn, frame.record)).collect();
    remote.endpoint.landed(participant, landed, Vec::new()).await.unwrap();
    assert!(remote.endpoint.mail(participant).await.unwrap().is_empty());
    assert!(remote.database.home.completeness(participant, v).await.unwrap());
}

/// A registration whose reply is lost is a lease that expires: the repeated call took a new one, and the lost one is
/// gone once its lease ran out, so a renewal of it is answered a new registration.
#[tokio::test]
async fn a_registration_whose_reply_was_lost_expires() {
    let remote = staged_remote(1).await;
    let port = RemoteShardPort::new(remote.home_side());
    remote.plan.drop_next("register", 1);
    let kept = port.register(None).await.unwrap();
    assert_eq!(remote.plan.calls("register"), 2);
    let leaked = kept.id - 1;
    assert_ne!(leaked, kept.id);
    // The lease clock is ticked past the TTL, not slept: only liveness reads it.
    let later = std::time::Instant::now() + crate::ATTACH_TTL + std::time::Duration::from_millis(100);
    let renewed = remote.endpoint.home().register_at(Some(leaked), later);
    assert_ne!(renewed.id, leaked, "the lost registration expired: its renewal is a new registration");
}

/// SHARD-v2 §3: home answers a remote Register a finite ttl, so a dead follower's registration expires and cannot hold
/// the backstop Mark forever; only the in-process default port, which writes no Mark, answers `Duration::MAX`.
#[tokio::test]
async fn a_remote_register_answers_a_finite_ttl_and_expires() {
    let remote = staged_remote(2).await;
    let port = RemoteShardPort::new(remote.home_side());
    let registered = port.register(None).await.unwrap();
    assert!(registered.ttl < std::time::Duration::MAX, "a remote registration is a finite lease");
    assert_eq!(registered.ttl, crate::ATTACH_TTL);
    // The lease clock is ticked past the TTL, not slept: the unrenewed registration is gone, its renewal a new one.
    let later = std::time::Instant::now() + registered.ttl + std::time::Duration::from_millis(100);
    let renewed = remote.endpoint.home().register_at(Some(registered.id), later);
    assert_ne!(renewed.id, registered.id, "a registration nobody renewed expired");
}

/// SHARD-v2 R73 at N > 1: a port that reaches home over the network and reads no pool of its own reads which custody slot holds
/// a reaction cursor's pending firing through home's seat, answering exactly what home's own port answers; before it refused, and a
/// cursor advance whose firing a participant held stayed guarded where it was, refused stale. GUESSED: `staged_remote`'s home side
/// counts each transported call by its name.
#[tokio::test]
async fn a_follower_port_reads_reaction_custody_through_home() {
    let remote = staged_remote(2).await;
    let port = RemoteShardPort::new(remote.home_side());
    let interest = uuid::Uuid::from_u128(0x7e);
    let codes = |answer: Result<Option<uuid::Uuid>>| answer.map_err(|error| error.code.name.to_owned());
    let at_home = codes(OwnerPort::custody_firing(remote.database.home.as_ref(), None, interest, b"home").await);
    let through_follower = codes(port.custody_firing(None, interest, b"home").await);
    assert_eq!(through_follower, at_home, "the follower reads home's answer");
    assert_eq!(remote.plan.calls("custody_firing"), 1, "the read crossed the transport once");
}

/// A node without a writer asks home for a Mark and for state, and grants nothing.
#[tokio::test]
async fn a_follower_port_marks_and_registers_and_owns_no_stream() {
    let remote = staged_remote(2).await;
    let port = RemoteShardPort::new(remote.home_side());
    assert!(port.mark(Version(0), None).await.unwrap() >= Version(0));
    assert!(port.register(None).await.is_ok());
    let refused = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap_err();
    assert_eq!(refused.kind, rtdb_writer::errors::SHARD_UNSUPPORTED.kind);
}

/// N = 1: nothing is built; a one-shard database has no endpoint, no listener and no peer call to make.
#[tokio::test]
async fn a_database_of_one_shard_makes_no_remote_call() {
    let remote = staged_remote(1).await;
    assert!(remote.ports.is_empty());
    assert_eq!(remote.plan.calls("grant_batch"), 0);
    assert!(remote.database.home.placement().own_streams().next().is_none());
}

/// A grant is one call: the reports, the hold acknowledgement and the mail ride in it, so a grant makes none of the calls
/// they used to be.
#[tokio::test]
async fn a_grant_is_one_call_to_home_with_its_reports_and_mail() {
    let remote = staged_remote(2).await;
    let port = &remote.ports[&ShardId(1)];
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    assert!(!granted.grants.is_empty());
    for separate in ["owed", "ack_holds", "mail", "landed", "refused", "release", "lost", "remail", "lost_mail"] {
        assert_eq!(remote.plan.calls(separate), 0, "a grant makes no separate {separate} call");
    }
    assert!(remote.plan.calls("grant_batch") >= 1);
}

/// A batch repeated under its key, after home came to owe the shard mail, answers the grant it made: the version is not
/// orphaned by the mail that arrived since.
#[tokio::test]
async fn a_batch_repeated_under_its_key_answers_the_grant_it_made_not_the_mail_owed_since() {
    let remote = staged_remote(3).await;
    let (coordinator, participant) = (ShardId(1), ShardId(2));
    let key = CallKey { id: 70, after: 70 };
    let first = remote.endpoint.grant_batch(key, ask(participant, 1, HOME_EPOCH), Vec::new()).await.unwrap();
    let granted = first.granted.clone().expect("home owes the participant nothing yet");
    // A transaction over the participant makes home owe it a hold.
    let participants = BTreeSet::from([ShardId::HOME, coordinator, participant]);
    let xact = remote.ports[&coordinator].grant_xact(xact_ask(coordinator, participants)).await.unwrap();
    let vector = granted.vector.unwrap();
    let ask = GrantAsk { vector_seen: vector.to, ..ask(participant, 1, HOME_EPOCH) };
    let again = remote.endpoint.grant_batch(key, ask, Vec::new()).await.unwrap();
    assert!(again.mail.is_empty() && again.lost_floor.is_none());
    let again = again.granted.unwrap();
    assert_eq!(again.grants, granted.grants, "the same key answers the same grant");
    let delta = again.vector.unwrap();
    assert_eq!(delta.from, vector.to);
    assert_eq!(delta.changed[&participant], xact.grants.last().unwrap().version);
}

/// A report carried by a batch is applied once however often the batch is repeated: a landed report repeated finds its
/// mail settled.
#[tokio::test]
async fn a_report_carried_by_a_repeated_batch_is_applied_once() {
    let remote = staged_remote(2).await;
    let shard = ShardId(1);
    let released = Report::Release(Vec::new());
    for id in [80, 81] {
        let key = CallKey { id, after: id };
        let answer = remote.endpoint.grant_batch(key, ask(shard, 1, HOME_EPOCH), vec![released.clone(), released.clone()]).await.unwrap();
        assert!(answer.lost_floor.is_none());
    }
    assert!(remote.endpoint.mail(shard).await.unwrap().is_empty());
}

/// A submit is one Home call before its append. The owner reads the census fence through its log.
#[tokio::test]
async fn a_batch_of_submits_makes_one_home_call_each_and_none_of_the_separate_ones() {
    let remote = staged_remote(2).await;
    let shard = ShardId(1);
    let port = &remote.ports[&shard];
    const N: usize = 3;
    for _ in 0..N {
        let granted = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap();
        let v = granted.grants[0].version;
        port.submit(FrameBatch {
            terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
            frames: vec![ShardFrame::record(v, Record::Beacon)],
        }).await.unwrap();
    }
    for separate in ["owed", "home_epoch", "census_fence", "admit", "mail", "ack_holds"] {
        assert_eq!(remote.plan.calls(separate), 0, "a submit makes no separate {separate} call");
    }
    assert_eq!(remote.plan.calls("submit_batch"), N, "each submit is one call to home");
    assert_eq!(remote.plan.calls("grant_batch"), N);
}

/// A lost reply to the submit call repeats it: the batch is admitted once and lands once.
#[tokio::test]
async fn a_submit_whose_reply_was_lost_is_repeated_and_lands_once() {
    let remote = staged_remote(2).await;
    let shard = ShardId(1);
    let port = &remote.ports[&shard];
    let granted = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap();
    let v = granted.grants[0].version;
    remote.plan.drop_next("submit_batch", 1);
    port.submit(FrameBatch {
        terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(v, Record::Beacon)],
    }).await.unwrap();
    assert_eq!(remote.plan.calls("submit_batch"), 2, "the call was repeated once");
    assert_eq!(own_records(&remote.databases, 1).iter().filter(|(version, _)| *version == v).count(), 1);
}

#[tokio::test]
async fn the_owner_rereads_the_census_fence_after_receiving_its_grant() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let fence = Arc::new(AtomicI64::new(i64::MIN));
    let register = Arc::clone(&fence);
    let databases = Arc::new(MemoryShardDatabases::new().with_census_fence(
        Arc::new(move || Some(Timestamp(register.load(Ordering::SeqCst)))),
    ));
    let remote = staged_remote_over(2, databases).await;
    let shard = ShardId(1);
    let port = Arc::clone(&remote.ports[&shard]);
    let mut writer = remote.database.writer_on(shard, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let committed = Version(version(&writer.transact(&[delete(b"census", ONE)]).await[0]));
    let (_, frame) = remote.databases.frames(database_of(shard.0)).unwrap().into_iter()
        .find(|(lsn, frame)| frame.version(*lsn).unwrap() == committed).unwrap();
    let stamp = rtdb_writer::writer::record_min_commit_ts(&frame.record, &frame.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap();
    let grant = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap().grants[0];
    fence.store(stamp.0 + 1, Ordering::SeqCst);
    let mut append = ShardFrame::record(grant.version, frame.record);
    append.sections = frame.sections;
    let refusal = port.submit(FrameBatch {
        terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(), frames: vec![append],
    }).await.unwrap_err();

    assert!(crate::is_stale(&refusal));
    assert_eq!(remote.database.home.stream_head(shard), Some(committed));
    assert!(remote.databases.frames(database_of(shard.0)).unwrap().into_iter()
        .all(|(lsn, frame)| frame.version(lsn).unwrap() != grant.version));
    assert!(remote.database.home.completeness(shard, grant.version).await.unwrap());
    assert_eq!(remote.plan.calls("census_fence"), 0);
}
