use std::{env, fs, time::Duration};

use serde::Deserialize;
use serde_json::json;
use tokio::sync::oneshot;

use super::*;

const WRITES: [u8; 2] = [3, 4];
const OUTAGE: u64 = 400;
const RECOVERY_BUDGET: Duration = Duration::from_secs(8);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Before {
    Left,
    Right,
    DeliverRight,
    Checkpoint,
    PartitionWriter,
    RestartSurvivor,
    StopOutsider,
    LoseLeft,
}

impl Before {
    fn name(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Right => "right",
            Self::DeliverRight => "deliver_right",
            Self::Checkpoint => "checkpoint",
            Self::PartitionWriter => "partition_writer",
            Self::RestartSurvivor => "restart_survivor",
            Self::StopOutsider => "stop_outsider",
            Self::LoseLeft => "lose_left",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum After {
    RetryLeft,
    RetryRight,
    HeldRead,
    FreshWrite,
}

impl After {
    fn name(self) -> &'static str {
        match self {
            Self::RetryLeft => "retry_left",
            Self::RetryRight => "retry_right",
            Self::HeldRead => "held_read",
            Self::FreshWrite => "fresh_write",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    schema_version: u32,
    seed: u64,
    keeper: usize,
    cut: ReplyCut,
    before: Vec<Before>,
    after: Vec<After>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReplyCut {
    Delivery,
    Journal,
}

type Delivery = (oneshot::Sender<Receipt>, oneshot::Receiver<Receipt>, Receipt);

fn started(step: &str) {
    println!("DST_STEP {}", json!({ "step": step }));
}

fn reached(step: &str, data: serde_json::Value) {
    println!("DST_REACHED {}", json!({ "step": step, "data": data }));
}

fn expect(law: &str, holds: bool) {
    if !holds {
        println!("DST_VIOLATION {}", json!({ "law": law }));
    }
    assert!(holds, "{law}");
}

fn mutations(seed: u64, client: usize) -> [Mutation; 2] {
    let value = format!("{:016x}", mix(seed.wrapping_add(client as u64)));
    [
        Mutation { key: "model/shared".into(), value: Some(value.clone()) },
        Mutation { key: format!("model/client-{client}"), value: Some(value) },
    ]
}

async fn check_cut(writer: &mut MultiDatabase, model: &Model, receipt: ExpectedReceipt) {
    for layout in [Layout::Values, Layout::Reverse, Layout::KeysOnly, Layout::Slices] {
        let pages = store_pages(writer, At::Exactly(receipt.cut.basis), layout).await;
        expect("exact_ordered_cut", oracle::check_pages(&pages, &model.pages(receipt.cut, layout)).is_ok());
    }
}

async fn run_plan(plan: Plan) {
    assert_eq!(plan.schema_version, 1);
    assert!(plan.keeper < 3 && plan.before.len() <= 8 && (1..=4).contains(&plan.after.len()));

    started("setup");
    let mut keepers = testing::Cluster::in_memory(testing::Options::new(SIGNED_PRINCIPALS).seed(plan.seed))
        .await.unwrap();
    let writer_journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let stream = writer_journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let mut holder = cluster
        .node_on(DATABASE, stream, 1, writer_journal.clone())
        .with_history_journal(writer_journal.clone());
    let faults = Arc::new(FaultJournal::new(writer_journal.clone()));
    holder.stream.set_test_journal(faults.clone());
    holder.create().await.unwrap();
    let Role::Writer(old_epoch) = holder.tick(&live(1)).await.unwrap() else { panic!("initial writer not admitted") };

    let mut model = Model::default();
    let boot = [Mutation { key: "model/shared".into(), value: Some("initial".into()) }];
    let boot_receipt = expected_receipt(&observer, stream, 1, 20).await;
    cluster.at(20);
    check_receipt(boot_receipt, &holder.transact(&transaction(1, &boot)).await.unwrap(), false);
    model.commit(boot_receipt, &boot);
    holder.checkpoint(Vec::new()).await.unwrap();
    let initial = observer.retained_prefix(stream).await.unwrap();
    expect("initial_checkpoint_published", initial.checkpoint.is_some());
    let historical = [Mutation { key: "model/anchor".into(), value: Some("held".into()) }];
    cluster.at(40);
    let held = expected_receipt(&observer, stream, 2, 40).await;
    check_receipt(held, &holder.transact(&transaction(2, &historical)).await.unwrap(), false);
    model.commit(held, &historical);
    holder.hold_journal(HOLD, initial.floor, None).await.unwrap();
    let retain = StoreVersionHoldRequest::Retain { basis: held.cut.basis, expires_at: Timestamp(10_000), change_history: true };
    let StoreVersionHoldReply::Held(hold) = holder.store_version_hold(READER, retain).await.unwrap() else {
        panic!("historical watch hold was not established");
    };
    let held_model = model.clone();
    let (_, ensemble) = keepers.journal(SIGNED_PRINCIPALS[2]).unwrap().verified_authority(stream).await.unwrap();
    let outsider = ensemble[plan.keeper];
    let survivor = ensemble[(plan.keeper + 1) % ensemble.len()];
    let codec = holder.stream.clone();
    let holder = Arc::new(Mutex::new(holder));
    let mut writes = Some(Arc::new(WritePipeline::start(holder.clone())));
    let inputs = [mutations(plan.seed, 0), mutations(plan.seed, 1)];
    let requests = [transaction(WRITES[0], &inputs[0]), transaction(WRITES[1], &inputs[1])];
    let mut deliveries: [Option<Delivery>; 2] = [None, None];
    let mut left_at_journal = None;
    let mut originals = [None, None];
    let mut cuts = Vec::new();
    let mut pre_outage = None;
    let mut stopped = false;
    reached("setup", json!({ "floor": initial.floor.0, "held": held.cut.basis.position() }));

    for (index, action) in plan.before.into_iter().enumerate() {
        let name = action.name();
        started(name);
        let tick = 42 + (index as u64 * 2);
        cluster.at(tick as i64);
        match action {
            Before::Left | Before::Right => {
                let client = matches!(action, Before::Right) as usize;
                assert!(originals[client].is_none());
                let expected = expected_receipt(&observer, stream, WRITES[client], tick).await;
                let position = Lsn(expected.cut.basis.position());
                let writer = writes.as_ref().unwrap();
                let before_rtdb_apply = client == 0 && plan.cut == ReplyCut::Journal;
                if before_rtdb_apply {
                    assert!(originals[1].is_some(), "the right write must precede the journal cut");
                    let gate = faults.gate_append_reply(stream, old_epoch, position);
                    let writer = writer.clone();
                    let request = requests[client].clone();
                    let mut pending = Box::pin(async move { writer.transact(request).await });
                    let reply = tokio::select! {
                        result = &mut pending => panic!("write returned before the journal reply gate: {result:?}"),
                        reply = gate.reached() => reply.unwrap(),
                    };
                    expect("journal_quorum_reached", reply.result() == &Ok(position));
                    left_at_journal = Some((pending, reply));
                } else {
                    let receipt = writer.transact(requests[client].clone()).await.unwrap();
                    expect("fresh_receipt", expected.check(&receipt, false).is_ok());
                    let (send, receive) = oneshot::channel();
                    deliveries[client] = Some((send, receive, receipt));
                }
                let (leaf, bytes) = chosen_record(&observer, stream, position).await;
                expect("original_writer_certified", leaf.writer_epoch == old_epoch);
                check_chosen_request(&codec, position, &bytes, expected, &requests[client]).await;
                model.commit(expected, &inputs[client]);
                cuts.push((expected, model.clone()));
                originals[client] = Some((expected, leaf));
                reached(name, json!({ "position": position.0, "tick": tick, "before_rtdb_apply": before_rtdb_apply }));
            }
            Before::DeliverRight => {
                let (send, receive, receipt) = deliveries[1].take().expect("right client has a pending reply");
                send.send(receipt).unwrap();
                expect("delivered_reply", originals[1].as_ref().unwrap().0.check(&receive.await.unwrap(), false).is_ok());
                reached(name, json!({}));
            }
            Before::Checkpoint => {
                assert!(
                    plan.cut == ReplyCut::Delivery && writes.is_some(),
                    "checkpoint requires a live holder without a pending journal cut"
                );
                let mut local = holder.lock().await;
                let capture = local.capture_checkpoint(1).await.unwrap().expect("pending checkpoint work");
                let through = capture.through();
                let prepared = local.checkpoint_builder().build(capture).await.unwrap();
                expect("checkpoint_respects_hold", matches!(local.announce_checkpoint(prepared).await.unwrap(), Announcement::Retained(_)));
                expect("trim_respects_hold", oracle::check_hold(&observer.retained_prefix(stream).await.unwrap(), initial.floor).is_ok());
                reached(name, json!({ "through": through.0 }));
            }
            Before::RestartSurvivor => {
                assert!(!stopped, "restart before the permanent outage");
                keepers.stop(survivor).await.unwrap();
                keepers.restart(survivor).await.unwrap();
                reached(name, json!({}));
            }
            Before::PartitionWriter => {
                assert!(!stopped, "partition a live keeper before stopping it");
                keepers.partition(SIGNED_PRINCIPALS[0], outsider);
                reached(name, json!({ "slot": plan.keeper }));
            }
            Before::StopOutsider => {
                assert!(!stopped);
                let pre_head = observer.head(stream).await.unwrap();
                let pre_cut = observer.cut(stream, pre_head).await.unwrap();
                pre_cut.verify(observer.anchor()).unwrap();
                pre_outage = Some((pre_head, pre_cut));
                keepers.stop(outsider).await.unwrap();
                stopped = true;
                reached(name, json!({ "slot": plan.keeper }));
            }
            Before::LoseLeft => {
                assert!(originals[1].is_some(), "another write must finish while the left reply is held");
                if let Some((pending, reply)) = left_at_journal.take() {
                    drop(pending);
                    drop(writes.take());
                    let _ = reply.drop_reply();
                    reached(name, json!({ "holder_crashed_before_apply": true }));
                } else {
                    let (send, receive, _) = deliveries[0].take().expect("left client has a pending reply");
                    drop(send);
                    expect("left_reply_lost", receive.await.is_err());
                    reached(name, json!({ "holder_crashed_before_apply": false }));
                }
            }
        }
    }

    started("takeover");
    assert!(stopped && deliveries.iter().all(Option::is_none));
    let (pre_outage_head, pre_outage_cut) = pre_outage.expect("pre-outage certified cut");
    let originals = originals.map(|entry| entry.expect("both clients chose a write"));
    let before_takeover = observer.head(stream).await.unwrap();
    let prefix = observer.retained_prefix(stream).await.unwrap();
    expect("hold_floor_before_takeover", oracle::check_hold(&prefix, initial.floor).is_ok());
    drop(writes);
    drop(holder);
    cluster.at(OUTAGE as i64);
    let deadline = tokio::time::Instant::now() + RECOVERY_BUDGET;
    let mut successor = cluster.signed_node(&keepers, stream, 2);
    let admission = tokio::time::timeout_at(deadline, successor.tick(&live(2))).await;
    expect("degraded_core_writer_admitted", matches!(&admission, Ok(Ok(Role::Writer(_)))));
    let Ok(Ok(Role::Writer(epoch))) = admission else { unreachable!() };
    expect("successor_epoch_advanced", epoch.0 > old_epoch.0);
    let reopened_pre_outage = observer.cut(stream, pre_outage_head).await.unwrap();
    reopened_pre_outage.verify(observer.anchor()).unwrap();
    expect("tail_cut_preserved", reopened_pre_outage.same_prefix(&pre_outage_cut));
    let reopened_cut = observer.cut(stream, before_takeover).await.unwrap();
    reopened_cut.verify(observer.anchor()).unwrap();
    let mut tail = Vec::new();
    for at in prefix.floor.0..=before_takeover.0 {
        let at = Lsn(at);
        let proof = observer.inclusion(stream, at, before_takeover).await.unwrap();
        let leaf = proof.verify(observer.anchor()).unwrap();
        expect("same_signed_cut", proof.cut().same_prefix(&reopened_cut));
        let page = observer.read(stream, at, 1, Duration::ZERO).await.unwrap();
        let [(position, bytes)] = page.records.as_slice() else { panic!("retained record has no surviving copy") };
        let observed: [u8; 32] = Sha256::digest(bytes).into();
        expect("certified_suffix", *position == at && leaf.at == at && leaf.stream == stream && leaf.payload_sha256 == observed);
        tail.push((at, leaf.writer_epoch, leaf.payload_sha256));
    }
    for (expected, original) in &originals {
        expect(
            "both_originals_in_recovery_core",
            tail.contains(&(Lsn(expected.cut.basis.position()), original.writer_epoch, original.payload_sha256)),
        );
    }
    reached("takeover", json!({ "epoch": epoch.0, "tail_count": tail.len(), "floor": prefix.floor.0 }));

    let successor = Arc::new(Mutex::new(successor));
    let writes = WritePipeline::start(successor.clone());
    let mut retried = [false; 2];
    let mut read_held = false;
    let mut progress = false;
    for (index, action) in plan.after.into_iter().enumerate() {
        let name = action.name();
        started(name);
        let tick = OUTAGE + (index as u64 * 2);
        cluster.at(tick as i64);
        match action {
            After::RetryLeft | After::RetryRight => {
                let client = matches!(action, After::RetryRight) as usize;
                assert!(!retried[client]);
                let before = observer.head(stream).await.unwrap();
                let original = originals[client].0;
                let receipt = writes.transact(requests[client].clone()).await.unwrap();
                expect("exact_original_receipt", original.check(&receipt, true).is_ok());
                expect("altered_retry_refused", writes.transact(store_write(WRITES[client], b"model/shared", Some(b"wrong"))).await.unwrap_err().code == "rtdb/idempotency-key");
                expect("retry_does_not_append", observer.head(stream).await.unwrap() == before);
                retried[client] = true;
                reached(name, json!({ "position": original.cut.basis.position() }));
            }
            After::HeldRead => {
                assert!(!read_held);
                let mut local = successor.lock().await;
                expect("hold_reopened", local.store_version_hold(READER, StoreVersionHoldRequest::Reopen(hold.key)).await.unwrap() == StoreVersionHoldReply::Held(hold));
                let point = StoreReadPoint::Read(At::Exactly(held.cut.basis));
                let id = [9; 16];
                let receiver = watch_receiver(8);
                let turn = local.enter_held_store_turn(point, READER, hold.key, id, receiver).await.unwrap();
                expect("held_turn_basis", turn.basis() == held.cut.basis);
                check_cut(&mut local, &held_model, held).await;
                local.check_local_store_basis(held.cut.basis, &[], Some(&turn)).await.unwrap();
                drop(turn);
                local.finish_held_store_watch(StoreVersionHoldKey { basis: held.cut.basis, id }, READER, receiver).await.unwrap();
                for (cut, state) in &cuts {
                    check_cut(&mut local, state, *cut).await;
                }
                read_held = true;
                reached(name, json!({ "position": held.cut.basis.position() }));
            }
            After::FreshWrite => {
                assert!(!progress);
                let probe = [Mutation { key: "model/probe".into(), value: Some("after".into()) }];
                let expected = expected_receipt(&observer, stream, 5, tick).await;
                let receipt = tokio::time::timeout_at(deadline, writes.transact(transaction(5, &probe))).await;
                expect("recovery_progress", receipt.as_ref().is_ok_and(|result| {
                    result.as_ref().is_ok_and(|receipt| expected.check(receipt, false).is_ok())
                }));
                model.commit(expected, &probe);
                check_cut(&mut *successor.lock().await, &model, expected).await;
                let before = observer.head(stream).await.unwrap();
                let stale = writer_journal.append(stream, old_epoch, next(before).unwrap(), vec![Bytes::from_static(b"stale")]).await;
                expect("stale_writer_fenced", stale == Err(JournalError::Fenced { current: epoch }));
                expect("stale_writer_does_not_append", observer.head(stream).await.unwrap() == before);
                progress = true;
                reached(name, json!({ "position": expected.cut.basis.position(), "ticks_since_takeover": tick - OUTAGE }));
            }
        }
    }

    assert!(progress);
    started("complete");
    writes.shutdown().await.unwrap();
    keepers.shutdown().await.unwrap();
    reached("complete", json!({ "seed": plan.seed }));
}

#[tokio::test]
#[ignore = "requires a plan supplied by the Bijection deterministic exploration runner"]
async fn execute_generated_history() {
    let path = env::var_os("BIJECTION_DST_HISTORY").expect("history plan path");
    let plan = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    tokio::time::timeout(TIMEOUT, Box::pin(run_plan(plan))).await.expect("generated history stalled");
}
