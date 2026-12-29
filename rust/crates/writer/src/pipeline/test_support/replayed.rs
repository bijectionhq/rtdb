//! Whether a writer holds the state that a replay of its own log reaches ([`rtdb_tx::replay::Served`]).

use crate::pipeline::WriterCore;

/// Refuses a writer whose state differs from a replay of its log, and names each part that does.
#[track_caller]
pub(crate) fn assert_replay_agrees(writer: &WriterCore) -> impl Future<Output = ()> + '_ {
    let caller = std::panic::Location::caller();
    async move {
        let differences = writer.state().served()
            .differences(writer.db_log.log().as_ref(), writer.db_log.codec(), writer.catalogs(), writer.options.adapter_receipt_retention).await
            .unwrap_or_else(|refused| panic!("{caller}: a replay refuses the log of its writer: {refused}"));
        assert!(differences.is_empty(), "{caller}: the writer and a replay of its log differ in {differences:#?}");
    }
}
