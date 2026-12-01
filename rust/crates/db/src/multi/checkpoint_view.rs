use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_index::branches::BranchCut;
use rtdb_storage::ObjectStore;
use rtdb_tx::transact::TransactState;
use rtdb_types::{Anomaly, EntityId, MemoryBudget, MemoryReservation, Result, TableRef};

use super::{hold::Holds, sql_checkpoint::SqlRunView, writer_checkpoint::Reader};
use crate::{journal::Stream, replay::{CheckpointControl, JournalCoordinates, ReplayBase, VerifiedCheckpoint}};

pub(super) struct CheckpointView {
    pub(super) cut: BranchCut,
    pub(super) coordinates: JournalCoordinates,
    pub(super) lease_until: i64,
    pub(super) holds: Holds,
    pub(super) transactions: TransactState,
    pub(super) writer: Option<Arc<Reader>>,
    pub(super) runs: Option<SqlRunView>,
    pub(super) changes: BTreeMap<TableRef, BTreeSet<EntityId>>,
    pub(super) charge: Option<Arc<MemoryReservation>>,
}

impl CheckpointView {
    pub(super) async fn open(
        stream: &Stream, store: &Arc<dyn ObjectStore>, base: &ReplayBase, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let checkpoint = &base.checkpoint;
        let verified = VerifiedCheckpoint::open(stream.database, store.as_ref(), stream.kms.as_ref(), checkpoint).await?;
        let image = &verified.manifest;
        let manifest = image.contents();
        if !checkpoint.restore {
            return Ok(SqlRunView::open_verified(&verified, Arc::clone(store), memory)?.map(|mut runs| Self {
                cut: runs.catalog.head(), coordinates: JournalCoordinates::default(), lease_until: runs.lease_until,
                holds: std::mem::take(&mut runs.journal_holds),
                transactions: TransactState::for_point_decision(runs.catalog.clone(), None),
                writer: runs.writer.take(), runs: Some(runs), changes: BTreeMap::new(), charge: None,
            }));
        }

        if manifest.recovery_base.is_none() { return Ok(None); }
        let control = CheckpointControl::decode(stream, base.announced, checkpoint, false, JournalCoordinates::default(),
            &manifest.files, &manifest.payload)?;
        let Some((restore, source)) = verified.prepared_restore(&control)? else { return Ok(None); };
        if !restore.is_paged() { return Ok(None); }
        let projected = restore.project(Arc::clone(store), stream.kms.as_ref(), image.generation, source, memory).await?;
        if projected.transactions.index().head() != control.cut {
            return Err(invalid("The restored SQL catalog differs from its sealed cut"));
        }
        Ok(Some(Self {
            cut: projected.cut, coordinates: control.coordinates, lease_until: control.until, holds: Holds::default(),
            transactions: projected.transactions, writer: Some(projected.reader), runs: projected.runs,
            changes: projected.changes, charge: Some(projected.charge),
        }))
    }
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/sql-checkpoint-prefix", message.to_owned())
}
