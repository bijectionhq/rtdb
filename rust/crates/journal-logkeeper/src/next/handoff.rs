use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use kernel_logkeeper::stream::testing::next::{Call, Cluster, Fault, FaultJournal, Options};
use rtdb_tenure::{
    FencedLog, TerminalLog,
    policy::{Observation, Plan, plan},
    port::{ClaimRefusal, Epoch as RtdbEpoch, Guard as RtdbGuard, Pos, TenureKind},
    session::next_epoch,
};

use super::{Epoch, Guard, Journal, JournalError, Lsn, Mode, Reader, StreamLog, seal_active};

pub(super) const WRITER: &str = "urn:logkeeper:client:rtdb-dst-writer";
pub(super) const SUCCESSOR: &str = "urn:logkeeper:client:rtdb-dst-successor";

#[tokio::test]
async fn kernel_handoff_activates_with_one_seal_after_custody() {
    let cluster = Cluster::in_memory(Options::new([WRITER, SUCCESSOR]).seed(41).spares(3))
        .await
        .unwrap();
    custody_handoff(cluster).await;
}

pub(super) async fn custody_handoff(mut cluster: Cluster) {
    let writer = FaultJournal::new(Arc::new(cluster.journal(WRITER).unwrap()));
    let successor = Arc::new(FaultJournal::new(Arc::new(
        cluster.journal(SUCCESSOR).unwrap(),
    )));
    let stream = writer.create(cluster.genesis(1)).await.unwrap();
    let epoch = Epoch(1);
    assert_eq!(writer.seal(stream, epoch, Guard::None).await, Ok(Lsn(0)));

    let records = [Bytes::from_static(b"first"), Bytes::from_static(b"second")];
    writer.inject(Call::Append, Fault::DropReply);
    assert_eq!(
        writer.append(stream, epoch, Lsn(1), records.to_vec()).await,
        Err(JournalError::Unavailable)
    );

    let custody = cluster.move_stream_custody(stream).await.unwrap();
    let access = StreamLog::new(successor.clone(), stream);
    let parked = access.head_lin(RtdbEpoch(0)).await.unwrap();
    assert_eq!(
        (parked.head, parked.epoch, parked.tenure),
        (Pos(2), RtdbEpoch(custody.0), Some(TenureKind::Custody))
    );
    assert!(!parked.ended && !parked.mine);
    let observation = Observation {
        active: true,
        holding: parked.mine,
        view_tenure: parked.tenure,
        preferred: Some(true),
        released: None,
        retiring: false,
        me: SUCCESSOR,
    };
    let Plan::Claim {
        guard: RtdbGuard::None,
        expect: None,
    } = plan(&observation, 3_000)
    else {
        panic!("activation did not select a direct claim after custody");
    };
    let candidate = next_epoch(parked.epoch).unwrap();
    let next = Epoch(candidate.0);
    assert_eq!(
        access.claim_guarded(candidate, RtdbGuard::None).await,
        Ok(Pos(2))
    );
    assert_eq!(successor.calls(Call::Seal), 1);
    let serving = access.head_lin(candidate).await.unwrap();
    assert_eq!(
        (serving.head, serving.epoch, serving.mine),
        (Pos(2), candidate, true)
    );

    let page = successor
        .read(stream, Lsn(1), 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        page.records,
        vec![(Lsn(1), records[0].clone()), (Lsn(2), records[1].clone())]
    );
    assert!(
        matches!(writer.append(stream, epoch, Lsn(3), vec![Bytes::from_static(b"stale")]).await, Err(JournalError::Fenced { current, .. }) if current >= custody)
    );
    assert_eq!(
        successor.end(stream, next, Lsn(1)).await,
        Err(JournalError::Conflict { head: Lsn(2) })
    );
    successor.end(stream, next, Lsn(2)).await.unwrap();

    let maintenance = cluster.journal(SUCCESSOR).unwrap();
    let terminal_epoch = Epoch(next.0 + 1);
    assert_eq!(
        maintenance.seal(stream, terminal_epoch, Guard::None).await,
        Ok(Lsn(2))
    );
    assert!(
        maintenance
            .head(stream, Mode::Linearizable)
            .await
            .unwrap()
            .ended
    );
    assert_eq!(
        seal_active(&maintenance, stream, terminal_epoch, Guard::None).await,
        Err(JournalError::Ended { size: Lsn(2) })
    );
    cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn kernel_guarded_seal_carries_the_keeper_activity_interval() {
    let mut cluster = Cluster::in_memory(Options::new([WRITER, SUCCESSOR]).seed(44))
        .await
        .unwrap();
    let writer = cluster.journal(WRITER).unwrap();
    let contender = Arc::new(cluster.journal(SUCCESSOR).unwrap());
    let stream = writer.create(cluster.genesis(1)).await.unwrap();
    assert_eq!(writer.seal(stream, Epoch(1), Guard::None).await, Ok(Lsn(0)));

    let quiet_ms = cluster.params().quiet_ms / 4;
    assert_eq!(
        contender
            .seal(stream, Epoch(2), Guard::Quiet { ms: quiet_ms })
            .await,
        Err(JournalError::Active { quiet_ms })
    );
    let own_head = writer.head(stream, Mode::Linearizable).await.unwrap();
    assert!(own_head.mine);

    let access = StreamLog::new(contender, stream);
    assert_eq!(
        access
            .claim_guarded(RtdbEpoch(2), RtdbGuard::Quiet { ms: quiet_ms })
            .await,
        Err(ClaimRefusal::Active)
    );
    let held = access.head_lin(RtdbEpoch(2)).await.unwrap();
    assert_eq!(held.epoch, RtdbEpoch(1));
    assert!(!held.mine && !held.ended);
    cluster.shutdown().await.unwrap();
}

#[tokio::test]
async fn kernel_read_only_client_cannot_seal_a_writer_stream() {
    const CLIENT: &str = "urn:logkeeper:client:rtdb-unauthorized-test";
    let mut cluster = Cluster::in_memory(Options::new([WRITER]).clients([CLIENT]).seed(45))
        .await
        .unwrap();
    let writer = cluster.journal(WRITER).unwrap();
    let client = cluster.journal(CLIENT).unwrap();
    let stream = writer.create(cluster.genesis(1)).await.unwrap();
    assert_eq!(writer.seal(stream, Epoch(1), Guard::None).await, Ok(Lsn(0)));
    assert_eq!(
        seal_active(&client, stream, Epoch(2), Guard::None).await,
        Err(JournalError::Unauthorized)
    );
    let view = client.head(stream, Mode::Linearizable).await.unwrap();
    assert_eq!(
        (view.head, view.epoch, view.mine),
        (Lsn(0), Some(Epoch(1)), false)
    );
    assert_eq!(
        writer
            .append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"held")])
            .await,
        Ok(Lsn(1))
    );
    cluster.shutdown().await.unwrap();
}
