//! Whether a writer holds the state that a replay of its own log reaches.
//!
//! A writer folds the records that it decided itself, a follower and a recovery fold what the log holds. Every part of the
//! state that a root stores is compared, so a difference is found before a root names it.

use rtdb_tx::replay::Committed;

use crate::pipeline::WriterCore;

/// Replays the log of `writer` from its newest root and compares the state with the one that the writer serves.
/// Call it after any run of writes that has nothing in flight.
#[track_caller]
pub(crate) fn assert_replay_agrees(writer: &WriterCore) -> impl Future<Output = ()> + '_ {
    let caller = std::panic::Location::caller();
    async move {
        let (replayed, _) = Committed::read_head(&writer.db_log, writer.catalogs(), writer.options.adapter_receipt_retention, None)
            .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly)
            .unwrap_or_else(|refused| panic!("{caller}: a replay refuses the log of its writer: {refused}"));
        let served = writer.state();
        let (live, replay) = (served.transactions.head(), replayed.transactions.head());
        assert_eq!(served.head, replayed.head, "{caller}: the end of the log");
        assert_eq!(served.witnessed, replayed.witnessed, "{caller}: the newest witness");
        assert_eq!(live.cut(), replay.cut(), "{caller}: the last transaction");
        assert_eq!(live.meta.snapshots().unwrap(), replay.meta.snapshots().unwrap(), "{caller}: the metadata that a root stores");
    }
}
