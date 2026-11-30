use std::{sync::Arc, time::Duration};

use rtdb_columnar::MemoryBudget;
use rtdb_directory::Checkpoint;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{deployment::CellStorage, keys::KeyService, replay_broker::Client};

use super::{Placement, WriterAdmission};
use crate::journal::retention_decision::{RetentionAction, retention_actions};

pub(crate) async fn maintain_with_sync(
    placement: &Placement,
    offered: Option<(WriterAdmission, Checkpoint)>,
    broker: Option<&Client>,
    keys: &Arc<dyn KeyService>,
    serving: &CellStorage,
    memory: &Arc<MemoryBudget>,
    releases: &TaskTracker,
    release_stop: &CancellationToken,
    limit: Duration,
    apple_sync: rtdb_storage::AppleSync,
) {
    placement.worker.reconcile_pending_releases().await;
    if let Some(broker) = broker {
        let erasure = placement.advance_installed_erasure(broker, keys);
        if let Ok(Err(error)) = tokio::time::timeout(limit, erasure).await {
            tracing::warn!(code = %error.code, "Installed erasure awaits custody evidence");
        }
    }
    for action in retention_actions() {
        match action {
            RetentionAction::DisposeExpired => {
                let _ = placement.dispose_withdrawn_workers().await;
            }
            RetentionAction::RetainSelected => {
                let _ = placement.retain_selected().await;
            }
            RetentionAction::Publish => {
                let publish =
                    placement.publish_checkpoint(keys, offered, serving, memory, releases, release_stop);
                if matches!(tokio::time::timeout(limit, publish).await, Ok(Ok(Some(_)))) {
                    let _ = placement.retain_selected().await;
                }
            }
        }
    }
    let _ = tokio::time::timeout(limit, placement.retire_unheld_checkpoint(keys)).await;
    let _ = tokio::time::timeout(limit, placement.settle_serving_receipts(serving, keys)).await;
    let _ = tokio::time::timeout(limit, placement.retire_serving_prefixes_with_sync(serving, keys, apple_sync)).await;
}
