use super::*;

pub(super) fn first_write_erasure(
    position: ReplicaPosition,
    write: &StagedWrite,
) -> Result<Option<CommittedErasure>> {
    for table in write.tables().values() {
        let Some(batch) = table.batch() else {
            continue;
        };
        for row in 0..batch.len() {
            if batch.header(row)?.op == EventOp::Erase {
                return Ok(Some(CommittedErasure {
                    transaction: write.tx_key(),
                    position,
                }));
            }
        }
    }
    Ok(None)
}

impl ReplicationDriver {
    pub(super) fn observe_erasure(
        &mut self,
        position: ReplicaPosition,
        write: &StagedWrite,
    ) -> Result<()> {
        if self.track_catalog_cut && self.first_erasure.is_none() {
            self.first_erasure = first_write_erasure(position, write)?;
        }
        Ok(())
    }
}
