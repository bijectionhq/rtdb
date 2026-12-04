use std::sync::Arc;

use prost::Message;

use super::Fixture;
use crate::flight_client::{Client, connect_linked_store_channel};

#[test]
fn shared_scheduler_successor_at_a_later_epoch_replays_the_original_append_through_flight() {
    use rtdb_store_api::v1 as store;
    use rtdb_simulation::scheduler::{Decision, Outcome, Quiescence, Scheduler};

    async fn append(client: &mut Client, request: &store::AppendRequest) -> (u64, i64) {
        let reply = client.action("rtdb.store.v1.Append", request.encode_to_vec().into()).await.unwrap();
        let reply = store::AppendReply::decode(reply[0].body.clone()).unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome else { panic!("{reply:?}"); };
        (stamp.version, stamp.micros)
    }

    fn run(replay: Option<&[Decision]>) -> Vec<Decision> {
        let quiescence = Quiescence::default();
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all().start_paused(true);
        quiescence.install(&mut builder);
        builder.build().unwrap().block_on(async {
            let (mut scheduler, io) = Scheduler::new(29, quiescence);
            scheduler.drive(async {
                for seed in 29..32 {
                    let mut fixture = Fixture::start(seed, io.clone()).await.unwrap();
                    let epoch = fixture.writer_epoch();
                    let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
                    let write = |id| store::AppendRequest {
                        key: vec![id; 16],
                        database_id: fixture.database_id().to_vec(),
                        writes: vec![store::Write {
                            key: vec![id],
                            value: Some(vec![id]),
                            ..Default::default()
                        }],
                        ..Default::default()
                    };
                    let original = write(1);
                    let mut fresh = write(2);
                    let stamp = append(&mut client, &original).await;
                    fresh.since = stamp.0;
                    let witness = fixture.witness(fixture.log_head().await.unwrap()).await.unwrap();

                    drop(client);
                    fixture.takeover().await.unwrap();
                    assert!(fixture.writer_epoch() > epoch);
                    let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
                    assert_eq!(fixture.witness(witness.position).await.unwrap(), witness);
                    assert_eq!(append(&mut successor, &original).await, stamp);
                    assert!(append(&mut successor, &fresh).await.0 > witness.position);
                    drop(successor);
                    fixture.shutdown().await.unwrap();
                }
            }, replay, |_| Outcome::Complete).await.unwrap();
            scheduler.trace().to_vec()
        })
    }

    std::thread::Builder::new()
        .stack_size(32 << 20)
        .spawn(|| {
            let recorded = run(None);
            assert!(!recorded.is_empty());
            assert_eq!(run(Some(&recorded)), recorded);
        }).unwrap().join().unwrap();
}

/// Runs `scenario` under the shared scheduler, then replays its recorded schedule and expects the same trace.
fn replays_identically<F, Fut>(seed: u64, scenario: F)
where
    F: Fn(rtdb_simulation::scheduler::Io) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()>,
{
    use rtdb_simulation::scheduler::{Decision, Outcome, Quiescence, Scheduler};

    let run = move |replay: Option<&[Decision]>| -> Vec<Decision> {
        let quiescence = Quiescence::default();
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all().start_paused(true);
        quiescence.install(&mut builder);
        builder.build().unwrap().block_on(async {
            let (mut scheduler, io) = Scheduler::new(seed, quiescence);
            scheduler.drive(scenario(io), replay, |_| Outcome::Complete).await.unwrap();
            scheduler.trace().to_vec()
        })
    };
    std::thread::Builder::new()
        .stack_size(32 << 20)
        .spawn(move || {
            let recorded = run(None);
            assert!(!recorded.is_empty());
            assert_eq!(run(Some(&recorded)), recorded);
        }).unwrap().join().unwrap();
}

fn dst_write(fixture: &Fixture, id: u8) -> rtdb_store_api::v1::AppendRequest {
    use rtdb_store_api::v1 as store;
    store::AppendRequest {
        key: vec![id; 16],
        database_id: fixture.database_id().to_vec(),
        writes: vec![store::Write { key: vec![id], value: Some(vec![id]), ..Default::default() }],
        ..Default::default()
    }
}

/// The append's stamp if it committed; `None` if the writer refused it, by status or by outcome.
async fn dst_append(client: &mut Client, request: &rtdb_store_api::v1::AppendRequest) -> Option<(u64, i64)> {
    use rtdb_store_api::v1 as store;
    let reply = client.action("rtdb.store.v1.Append", request.encode_to_vec().into()).await.ok()?;
    match store::AppendReply::decode(reply[0].body.clone()).unwrap().outcome {
        Some(store::append_reply::Outcome::Committed(stamp)) => Some((stamp.version, stamp.micros)),
        _ => None,
    }
}

#[test]
fn shared_scheduler_successor_whose_seal_faults_does_not_serve_and_a_retry_replays_the_original() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::LogCall;

    replays_identically(41, |io| async move {
        let mut fixture = Fixture::start(41, io).await.unwrap();
        let epoch = fixture.writer_epoch();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let original = dst_write(&fixture, 1);
        let stamp = dst_append(&mut client, &original).await.expect("the writer commits the original");
        let head = fixture.log_head().await.unwrap();
        let witness = fixture.witness(head).await.unwrap();
        drop(client);

        fixture.crash().await.unwrap();
        fixture.mount_successor(&[(LogCall::Seal, WriteError::Definite(Refusal::Unreachable))]).await.unwrap_err();
        assert_eq!(fixture.writer_epoch(), epoch);
        fixture.channel().await.unwrap_err();
        assert_eq!(fixture.log_head().await.unwrap(), head);

        fixture.mount_successor(&[]).await.unwrap();
        assert_eq!(fixture.writer_epoch(), epoch + 1);
        let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        assert_eq!(fixture.witness(head).await.unwrap(), witness);
        assert_eq!(dst_append(&mut successor, &original).await, Some(stamp));
        drop(successor);
        fixture.shutdown().await.unwrap();
    });
}

#[test]
fn shared_scheduler_writer_fenced_at_append_refuses_and_the_successor_commits_above_its_head() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::LogCall;

    replays_identically(43, |io| async move {
        let mut fixture = Fixture::start(43, io).await.unwrap();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let write = dst_write(&fixture, 1);
        let committed = dst_append(&mut client, &write).await.expect("the writer commits before the fault");
        let head = fixture.log_head().await.unwrap();
        let witness = fixture.witness(head).await.unwrap();

        fixture.inject(LogCall::Append, WriteError::Definite(Refusal::Fenced)).unwrap();
        let mut refused = dst_write(&fixture, 2);
        refused.since = committed.0;
        assert_eq!(dst_append(&mut client, &refused).await, None);
        assert_eq!(fixture.log_head().await.unwrap(), head);
        drop(client);

        fixture.takeover().await.unwrap();
        let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        assert_eq!(fixture.witness(head).await.unwrap(), witness);
        let stamp = dst_append(&mut successor, &refused).await.expect("the successor commits the refused append");
        assert!(stamp.0 > head);
        drop(successor);
        fixture.shutdown().await.unwrap();
    });
}

#[test]
fn an_administrator_runs_a_key_reclamation_pass_on_the_multi_writer() {
    use rtdb_native_api::deployment::{DeploymentAdminAction, DeploymentAdminAuthority};

    use rtdb_native_api::admin::v1::{ReclaimKeysRequest, ReclaimedKeys};

    #[derive(Debug)]
    struct Administrators;

    impl DeploymentAdminAuthority<rtdb_session::auth::Principal> for Administrators {
        fn authorize(&self, principal: &rtdb_session::auth::Principal, action: DeploymentAdminAction<'_>) -> rtdb_types::Result<()> {
            assert_eq!(principal.user_id(), Some("xtdb"));
            assert_eq!(action, DeploymentAdminAction::ReclaimKeys { deployment: "xtdb" });
            Ok(())
        }
    }

    replays_identically(47, |io| async move {
        let fixture = Fixture::start_administered(47, io, Arc::new(Administrators)).await.unwrap();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let body = ReclaimKeysRequest { deployment: "xtdb".into() }.encode_to_vec().into();
        let reply = client.action("rtdb.admin.v1.ReclaimKeys", body).await.unwrap();
        let reclaimed = ReclaimedKeys::decode(reply[0].body.clone()).unwrap();
        assert_eq!(reclaimed, ReclaimedKeys {
            deployment: "xtdb".into(), custody_groups: Vec::new(),
        });
        drop(client);
        fixture.shutdown().await.unwrap();
    });
}
