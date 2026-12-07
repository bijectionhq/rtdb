//! A written database's external source: delegates supervision exclusively to the root-injected
//! [`SourceRuntime`] over the passive [`IngestPort`] implemented by [`WriterHandle`]
//! (`dev/doc/source.allium`, Pass F §1.1, M1).

use std::sync::Arc;

use rtdb_source_state::{Cursor, SourceBinding};
use rtdb_tx::ingest::{IngestPort, SourceRunHandle, SourceRuntime};
use tokio_util::sync::CancellationToken;

use crate::WriterHandle;

/// Starts supervising the database's running source inside the writer's serving region.
///
/// The writer owns neither retry logic nor backoff clocks; `SourceRuntime::start` spawns one
/// `SourceSupervisor` Active Object per binding and hands back its task and `SourceStatusView`.
pub fn start_source_ingest(
    database_id: [u8; 16],
    runtime: &Arc<dyn SourceRuntime>,
    binding: SourceBinding,
    cursor: Option<Cursor>,
    writes: Arc<WriterHandle>,
    cancellation: CancellationToken,
) -> SourceRunHandle {
    let port: Arc<dyn IngestPort> = writes;
    runtime.start(database_id, binding, cursor, port, cancellation)
}
