use std::{future::Future, io, sync::Arc};

use kernel_logkeeper::stream::testing::{
    dst::{Decision, Io, Outcome, Quiescence, Scheduler},
    next::{Cluster, Options},
};
use tokio::runtime::Builder;

use super::{
    Epoch, Guard, Journal, JournalClient, MemberBound,
    handoff::{SUCCESSOR, WRITER, custody_handoff},
    verify_stamps,
};

const ATTESTER: &str = "urn:logkeeper:client:rtdb-dst-attester";

fn scheduled<F: Future>(
    seed: u64,
    replay: Option<&[Decision]>,
    workload: impl FnOnce(Io) -> F,
) -> io::Result<(F::Output, Vec<Decision>)> {
    let quiescence = Quiescence::default();
    let mut builder = Builder::new_current_thread();
    quiescence.install(&mut builder);
    builder
        .enable_all()
        .start_paused(true)
        .build()?
        .block_on(async {
            let (mut scheduler, io) = Scheduler::new(seed, quiescence);
            let result = scheduler
                .drive(workload(io), replay, |_| Outcome::Complete)
                .await?;
            Ok((result, scheduler.trace().to_vec()))
        })
}

#[test]
fn kernel_dst_preserves_an_uncertain_batch_through_custody_handoff() {
    let seed = 41;
    let work = |io| async move {
        let cluster =
            Cluster::scheduled(Options::new([WRITER, SUCCESSOR]).seed(seed).spares(3), io)
                .await
                .unwrap();
        custody_handoff(cluster).await;
    };
    let (_, tape) = scheduled(seed, None, work).unwrap();
    for operation in ["packet.request", "packet.reply", "wal.sync"] {
        assert!(
            tape.iter()
                .any(|decision| decision.ready[decision.chosen].operation == operation),
            "missing {operation} from the custody schedule"
        );
    }
    scheduled(seed, Some(&tape), work).unwrap();
}

#[test]
fn kernel_dst_attester_authenticates_distinct_keeper_bounds() {
    let seed = 42;
    let work = |io| async move {
        let options = Options::new([WRITER])
            .clients([ATTESTER])
            .timed()
            .seed(seed);
        let mut cluster = Cluster::scheduled(options, io).await.unwrap();
        let writer = cluster.journal(WRITER).unwrap();
        let stream = writer.create(cluster.genesis(1)).await.unwrap();
        writer.seal(stream, Epoch(1), Guard::None).await.unwrap();
        let chain = writer.verified_chain(stream).await.unwrap();

        let keepers = cluster.keepers();
        let client = JournalClient::from_transport(
            cluster.transport(ATTESTER).unwrap(),
            Arc::new(cluster.anchor().clone()),
            keepers.clone(),
        )
        .unwrap();
        let challenge = [42; 32];
        let stamps = [
            client.stamp(keepers[0], challenge).await.unwrap(),
            client.stamp(keepers[1], challenge).await.unwrap(),
        ];
        let verified = verify_stamps(&chain, &challenge, &stamps).unwrap();
        assert_eq!(
            verified.members(),
            &stamps.map(|stamp| MemberBound {
                keeper: stamp.keeper,
                lower_micros: stamp.lower_micros,
                upper_micros: stamp.upper_micros,
            })
        );
        assert!(verify_stamps(&chain, &[41; 32], &stamps).is_err());
        assert!(verify_stamps(&chain, &challenge, &[stamps[0]; 2]).is_err());
        cluster.shutdown().await.unwrap();
        verified
    };
    let (observed, tape) = scheduled(seed, None, work).unwrap();
    let (replayed, _) = scheduled(seed, Some(&tape), work).unwrap();
    assert_eq!(observed, replayed);
}
