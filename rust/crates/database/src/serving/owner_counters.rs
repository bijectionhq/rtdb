use rtdb_fold_persisted::history::{CounterPage, DbHead};
use rtdb_history::lineage::RestoreMark;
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
    pub page: CounterPage,
}

impl HostedDatabase {
    /// A caller-driven sweep. Demand for an owed counter can advance the
    /// existing keeper time floor even when the owner has no user writes.
    pub async fn owner_counter_page(
        &self,
        owner: u32,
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
            self.handle
                .writes
                .advance_idle_owner_time(captured.cut.basis.version(), Version(u64::MAX))
                .await?;
            self.capture_counter_page(owner, writer_epoch, due_through, after)
                .await
        })
        .await
    }

    async fn capture_counter_page(
        &self,
        owner: u32,
        writer_epoch: u64,
        due_through: Timestamp,
        after: Option<&Address>,
    ) -> Result<CounterCoverage> {
        let database = DatabaseId(self.database_id());
        if owner != rtdb_writer::cut_evidence::HOME_OWNER {
            return Err(rtdb_writer::cut_evidence::owner_certificate_required(Version(0)));
        }
        let head = self.linearizable_head().await?;
        let cut = head.cut();
        let meta = &head.registers().fold().meta;
        let floor = meta
            .witnessed_lo()
            .unwrap_or(Timestamp::MIN)
            .max(cut.system_time);
        Ok(coverage(
            meta,
            Tenure {
                database,
                owner,
                epoch: writer_epoch,
            },
            cut,
            floor,
            due_through,
            after,
            head.registers().owner_read_evidence().edep_at(cut.basis.version())?,
        ))
    }
}

fn coverage(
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
        last_restore: match home.restore_coverage(through.0) {
            rtdb_fold_persisted::history::RestoreCoverage::Last(mark) => Some(mark),
            rtdb_fold_persisted::history::RestoreCoverage::None => None,
        },
        erasure_dependency,
        page: home.owner_counter_page(tenure, through, floor, due_through, after),
    }
}
