//! What a writer call can do to its database: it reads the lifecycle records freely, and changes nothing without a [`Change`].

use rtdb_database::serving::{AdapterLifecyclePort, EraseStatusAnswer, HostedDatabase};
use rtdb_history::history_pin::{PinAccountAsked, PinRegister};
use rtdb_typed::submit::AdapterWriter;
use rtdb_value::{coord::TimedCut, error::Result};
use tokio_util::sync::CancellationToken;

use super::authority_step::Change;
use crate::protocol::WriterBinding;

/// The lifecycle port of an attachment. The port inside is private, so its verbs that change need [`Self::change`].
pub(super) struct Lifecycle<'a>(AdapterLifecyclePort<'a>);

impl<'a> Lifecycle<'a> {
    pub(super) fn of(database: &'a HostedDatabase) -> Self { Self(database.adapter_lifecycle()) }

    pub(super) fn change(self, _change: &Change) -> AdapterLifecyclePort<'a> { self.0 }

    pub(super) async fn erase_status(
        &self, position: u64, ordinal: u32, cancellation: &CancellationToken,
    ) -> Result<EraseStatusAnswer> {
        self.0.erase_status(position, ordinal, cancellation).await
    }

    pub(super) async fn pin_register(
        &self, asked: &[PinAccountAsked], cancellation: &CancellationToken,
    ) -> Result<(PinRegister, TimedCut)> {
        self.0.pin_register(asked, cancellation).await
    }
}

/// The writer that a publication verb names to the log, at `epoch`.
pub(super) fn append_as(_change: &Change, writer: &WriterBinding, epoch: u64) -> AdapterWriter {
    AdapterWriter { db_log: writer.db_log, epoch }
}
