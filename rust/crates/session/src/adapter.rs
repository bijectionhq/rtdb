use async_trait::async_trait;
use rtdb_cell::AdapterLifecycle;
use {rtdb_value::error::Result, rtdb_tx::adapter_request::{AdapterHandoff, AdapterReceipt, SubmitGrant, SubmitSeal}};
use tokio_util::sync::CancellationToken;

use crate::feeds::AdapterReader;

/// The byte-table adapter's exchange with a database: ranged reads, the feed of touches after a cursor, and submits and
/// handoffs under the writer epoch an exchange binds.
#[async_trait]
pub trait Adapter: AdapterReader {
    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    async fn adapter_writer(&self, cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterWriter>;

    /// The adapter's submit, under the writer epoch its exchange bound.
    /// An Exact request returns the original seal of its batch.
    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: SubmitSeal,
        grant: Option<SubmitGrant>, cancellation: &CancellationToken,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::writer_seal::WriterSeal>)>;

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    async fn adapter_handoff(&self, from_epoch: Option<u64>, cancellation: &CancellationToken) -> Result<AdapterHandoff>;

    /// The writer's seal of its committed tip, with its segment's genesis; `None` where this node does not write the
    /// database.
    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>>;

    /// The exact seal of the batch holding `position`, from the writer, keepers or retained evidence.
    /// A position without a committed frame is refused `CUT_UNSEALABLE`.
    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>>;

    /// Checks the exact writer epoch, reporting scope changes and suspensions before serving the call.
    async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()>;
}

/// The attachment an adapter exchange is admitted against.
pub trait AdapterAttachment: Send + Sync + 'static {
    fn database_id(&self) -> [u8; 16];
    fn adapter(&self) -> &dyn Adapter;
    /// The database's immutable birth feed key, when this attachment knows it.
    /// A capability whose coverage is feed-key ranges admits the database only when the ranges contain it.
    fn feed_key(&self) -> Option<&[u8]>;
}

/// A catalog attachment that serves adapter erases and feed holds.
pub trait AdapterLifecycleAttachment: AdapterAttachment {
    fn lifecycle(&self) -> &dyn AdapterLifecycle;
}
