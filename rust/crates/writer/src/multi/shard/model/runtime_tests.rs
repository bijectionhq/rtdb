//! The laws over histories recorded from the real runtime ([`super::runtime`]), each shard other than home over its own
//! database (SHARD-v2 §2), at N ∈ {1, 2, 4}.

use rtdb_format::log_record::shard::ShardId;
use rtdb_log::frame_header::FrameStream;

use super::harness::Faults;
use super::history::Body;
use super::laws;
use super::runtime::{Config, Recorded, record};
use super::workload::Shape;

fn checked(recorded: &Recorded, topology: &str) {
    if let Err(violation) = recorded.check() {
        panic!("{topology}: {violation}; faults: {}", recorded.history.faults.join("; "));
    }
    assert!(!recorded.history.acks.is_empty(), "{topology}: the runtime answered nothing");
}

/// Whether some frame of the history's log landed after a later version of another stream: its version is below one an
/// earlier frame of the log holds. The streams are in separate databases, so only the order the frames first landed in
/// puts one before the other.
fn lands_after_a_later_version(recorded: &Recorded) -> bool {
    let mut highest = None;
    recorded.history.log.iter().any(|record| {
        let version = record.version().expect("a record's header decodes");
        let below = highest.is_some_and(|highest| version < highest);
        highest = highest.max(Some(version));
        below
    })
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// V1, V2, V3, V4, V5, V9 and L-Serial hold over a runtime run with random placements and splits that adopt their
    /// giver's tail; at N = 1 the log is today's.
    async fn the_runtime_keeps_the_laws_through_splits(topology) {
        let recorded = record(&Config::of(&topology)).await;
        checked(&recorded, &format!("{topology:?}"));
        if topology.is_base_case() {
            laws::n1_is_today(&recorded.history).unwrap();
            assert_eq!(recorded.splits, 0, "{topology:?}: no split at N = 1");
        }
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// The laws hold on the runtime under paused shards fenced while their writer lives on, dead shards failed over,
    /// lost submissions and acknowledgements, and home failover.
    async fn the_runtime_keeps_the_laws_under_every_fault(topology) {
        let recorded = record(&Config::of(&topology).with_faults(Faults::ALL)).await;
        checked(&recorded, &format!("{topology:?}"));
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// With small batches and hot places, the laws hold on the runtime under every fault.
    async fn the_runtime_keeps_the_laws_on_hot_places_under_every_fault(topology) {
        let shape = Shape { transactions: 64, localities: 2, rows: 2, max_ops: 1 };
        let config = Config { batch: 2, ..Config::of(&topology).with_faults(Faults::ALL).with_shape(shape) };
        checked(&record(&config).await, &format!("{topology:?}"));
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// Shards merge back into home while home holds its own work, so each giver's tail lies above home's head; the
    /// laws hold across the merges, and above N = 1 some merge lands.
    async fn the_runtime_keeps_the_laws_across_merges_into_home(topology) {
        let recorded = record(&Config::of(&topology).with_merges(topology.shards - 1, true)).await;
        checked(&recorded, &format!("{topology:?}"));
        if topology.is_base_case() {
            assert_eq!(recorded.merges, 0, "{topology:?}: home never merges into itself");
        }
    }
}

#[test]
fn at_n_above_1_some_runtime_frame_lands_after_a_later_version_of_another_stream() {
    let later = (1..=16).any(|seed| {
        let recorded = super::matrix::block_on(record(&Config::new(4, seed)));
        checked(&recorded, &format!("N = 4, seed {seed}"));
        lands_after_a_later_version(&recorded)
    });
    assert!(later, "no N = 4 runtime run appended a frame after a later version of another stream");
}

#[test]
fn at_n1_the_runtime_writes_one_stream_of_home_frames_with_no_offset() {
    for seed in 1..=4 {
        let recorded = super::matrix::block_on(record(&Config::new(1, seed).with_faults(Faults::ALL)));
        checked(&recorded, &format!("N = 1, seed {seed}"));
        assert!(!lands_after_a_later_version(&recorded), "seed {seed}: a frame at N = 1 lands after a later version");
        for record in &recorded.history.log {
            let coordinates = record.coordinates().unwrap();
            assert_eq!(coordinates.stream, FrameStream::Home, "seed {seed}: a frame at N = 1 is home's");
            assert_eq!(coordinates.offset, 0, "seed {seed}: a frame at N = 1 is at its log position");
            if let Body::Tx { shard, .. } = &record.body {
                assert_eq!(*shard, ShardId::HOME);
            }
        }
    }
}

#[test]
fn faults_and_failovers_happen_in_runtime_runs() {
    let (mut failovers, mut faults) = (0, 0);
    for seed in 1..=8 {
        let recorded = super::matrix::block_on(record(&Config::new(4, seed).with_faults(Faults::ALL)));
        checked(&recorded, &format!("N = 4, seed {seed}"));
        failovers += recorded.failovers;
        faults += recorded.history.faults.len();
    }
    assert!(faults > 0, "no runtime run injected a fault");
    assert!(failovers > 0, "no runtime run failed home over");
}
