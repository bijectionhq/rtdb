use async_trait::async_trait;
use rtdb_cell::AdapterLifecycle;
use rtdb_types::{Result, Timestamp};
use tokio_util::sync::CancellationToken;

use crate::AdapterReader;

/// The byte-table adapter's exchange with a database: ranged reads, the feed of touches after a cursor, and submits and
/// handoffs under the writer epoch an exchange binds.
#[async_trait]
pub trait Adapter: AdapterReader {
    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    async fn adapter_writer(&self, cancellation: &CancellationToken) -> Result<rtdb_types::adapter::AdapterWriter>;

    /// The adapter's submit, under the writer epoch its exchange bound.
    /// With `exact`, the original seal kept for the batch the submission committed.
    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_types::adapter::Submit, exact: bool,
        grant_expiry: Option<Timestamp>, cancellation: &CancellationToken,
    ) -> Result<(AdapterReceipt, Option<rtdb_types::writer_seal::WriterSeal>)>;

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    async fn adapter_handoff(&self, from_epoch: Option<u64>, cancellation: &CancellationToken) -> Result<rtdb_tx::adapter::AdapterHandoff>;

    /// The writer's seal of its committed tip, with its segment's genesis; `None` where this node does not write the
    /// database.
    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_types::writer_seal::WriterSeal>>;

    /// The exact seal of the batch holding `position`, from the writer, keepers or retained evidence.
    /// A position without a committed frame is refused `CUT_UNSEALABLE`.
    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_types::writer_seal::WriterSeal>>;

    /// Checks the exact writer epoch, reporting scope changes and suspensions before serving the call.
    async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()>;
}

/// The applied cut and adapter outcome from a submission.
pub struct AdapterReceipt {
    pub basis: rtdb_types::rtdb_v1::Basis,
    pub system_time: Timestamp,
    pub adapter: Option<rtdb_types::adapter::Evidence>,
}

impl From<rtdb_tx::transact::Receipt> for AdapterReceipt {
    fn from(receipt: rtdb_tx::transact::Receipt) -> Self {
        Self { basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter }
    }
}

/// The attachment an adapter exchange is admitted against.
pub trait AdapterAttachment: Send + Sync + 'static {
    fn database_id(&self) -> [u8; 16];
    fn adapter(&self) -> Option<&dyn Adapter>;
    fn adapter_lifecycle(&self) -> Option<&dyn AdapterLifecycle>;
}
