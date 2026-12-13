use rtdb_fold_persisted::history::{CounterPage, DbHead};
use rtdb_history::lineage::RestoreMark;
use rtdb_shard::WriterShards as _;
use rtdb_typed::{
    fence::FenceIncarnation,
    owner_counter::{Address, Tenure},
};
use rtdb_value::coord::DatabaseId;

use super::*;

pub struct CounterCoverage {
    pub tenure: Tenure,
    pub cut: Cut,
    pub incarnation: FenceIncarnation,
    pub last_restore: Option<RestoreMark>,
    pub erasure_dependency: Option<u64>,
    pub placed: bool,
    pub page: CounterPage,
}

impl HostedDatabase {
    /// A caller-driven sweep. Demand for an owed counter can advance the
    /// existing keeper time floor even when the owner has no user writes.
    pub async fn owner_counter_page(
        &self,
        owner: ShardId,
        writer_epoch: u64,
        due_through: Timestamp,
        after: Option<&Address>,
    ) -> Result<CounterCoverage> {
        self.serve(async {
            let captured = self
                .capture_counter_page(owner, writer_epoch, due_through, after)
                .await?;
            if captured.page.next_due_micros.is_none() {
                return Ok(captured);
            }
            if self.handle.writes.is_sharded() {
                self.handle.writes.witness_owner_counters().await?;
            } else {
                self.handle
                    .writes
                    .advance_idle_owner_time(captured.cut.basis.version(), Version(u64::MAX))
                    .await?;
            }
            self.capture_counter_page(owner, writer_epoch, due_through, after)
                .await
        })
        .await
    }

    async fn capture_counter_page(
        &self,
        owner: ShardId,
        writer_epoch: u64,
        due_through: Timestamp,
        after: Option<&Address>,
    ) -> Result<CounterCoverage> {
        let read = self.adapter_witness_head().await?;
        let database = DatabaseId(self.database_id());
        if let Some(placed) = &read.placed {
            let reader = placed
                .reads
                .readers
                .get(&owner)
                .ok_or_else(missing_witness_owner)?;
            let epoch = reader.epoch();
            let pin = placed
                .reads
                .pin_cut(&BTreeSet::from([owner]), read.cut.basis.version())
                .await?;
            let held = pin.part(owner).ok_or_else(missing_witness_owner)?;
            let placement = read.head.shard_placement();
            let floor = placement
                .mark_w()
                .filter(|w| *w <= read.cut.basis.position())
                .and_then(|_| placement.mark_time_floor())
                .map(Timestamp)
                .unwrap_or(Timestamp::MIN)
                .max(read.cut.system_time);
            let coverage = coverage(
                &held.head().meta,
                &read.head.fold().meta,
                Tenure {
                    database,
                    owner: owner.0,
                    epoch,
                },
                read.cut,
                floor,
                due_through,
                after,
                pin.erasure_dependency()?,
            );
            pin.require_held()?;
            if reader.epoch() != epoch {
                return Err(missing_witness_owner());
            }
            return Ok(coverage);
        }
        if owner != ShardId::HOME {
            return Err(missing_witness_owner());
        }
        let head = self.linearizable_head().await?;
        let cut = head.cut();
        let meta = &head.fold().meta;
        let floor = meta
            .witnessed_lo()
            .unwrap_or(Timestamp::MIN)
            .max(cut.system_time);
        Ok(coverage(
            meta,
            meta,
            Tenure {
                database,
                owner: owner.0,
                epoch: writer_epoch,
            },
            cut,
            floor,
            due_through,
            after,
            head.owner_read_evidence().edep_at(cut.basis.version())?,
        ))
    }
}

fn coverage(
    owner: &DbHead,
    home: &DbHead,
    tenure: Tenure,
    cut: Cut,
    floor: Timestamp,
    due_through: Timestamp,
    after: Option<&Address>,
    erasure_dependency: Option<u64>,
) -> CounterCoverage {
    let through = cut.basis.version();
    let incarnation = FenceIncarnation {
        database: tenure.database,
        marker: Version(home.incarnation_at(through.0)),
    };
    CounterCoverage {
        tenure,
        cut,
        incarnation,
        last_restore: home
            .restores()
            .iter()
            .rev()
            .find(|restore| restore.at <= through.0)
            .map(|restore| restore.mark()),
        erasure_dependency,
        placed: {
            let at = home.shard_placement().mark_fold_state().placed_from();
            at != 0 && through.0 >= at
        },
        page: owner.owner_counter_page(tenure, through, floor, due_through, after),
    }
}
