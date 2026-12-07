use rtdb_fold_persisted::meta::{FoldMetaView, ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::EraseBasis;
use rtdb_fold_persisted::read::{AdmittedCut, DatabaseCapture, NonEmpty, Partition, Read, ReadPoint, ReadSelector};
use rtdb_fold_persisted::{HeadState, persisted::basis_ahead};
use super::read_files::DatabaseFiles;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::LogicalType, ordered::StructFields, id::TableRef, coord::{Cut as Basis, TimedCut as Cut}};

/// A held head from which statements load their tables at the selected cut.
#[derive(Clone, Debug)]
pub struct CapturedHead(HeadState);

impl From<HeadState> for CapturedHead {
    fn from(head: HeadState) -> Self {
        Self(head)
    }
}

impl CapturedHead {
    pub(crate) fn fold(&self) -> &HeadState {
        &self.0
    }

    pub fn cut(&self) -> Cut {
        self.0.cut()
    }

    pub fn check_not_undone(&self, position: u64) -> Result<()> {
        self.0.meta.check_not_undone(position)
    }

    pub fn surviving_position_at(&self, position: u64, time: rtdb_value::timestamp::Timestamp) -> u64 {
        self.0.meta.surviving_position_at(position, time)
    }

    pub fn census_register(&self) -> &rtdb_format::census::CensusRegister {
        self.0.meta.census_register()
    }

    pub fn census_register_at(&self, position: u64) -> &rtdb_format::census::CensusRegister {
        self.0.meta.census_register_at(position)
    }

    pub async fn exact(&self, storage: &DatabaseFiles, basis: Basis) -> Result<Cut> {
        exact(self, storage, basis).await
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.0.snapshot.tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.snapshot.contains_table(table)
    }

    pub fn table_shape(&self, table: &TableRef) -> (Option<i32>, StructFields<LogicalType>) {
        let snapshot = &self.0.snapshot;
        let oid = snapshot.table_entry(table).map(|entry| entry.oid as i32);
        (oid, snapshot.column_types(table))
    }

    /// How `table`'s rows are keyed, which places a read's predicates bound it to; a table this head cannot key is
    /// home's, so a read of it is routed to home.
    pub fn row_iids(&self, table: &TableRef) -> rtdb_keys::lineage::RowIids {
        self.0.snapshot.row_iids(table).unwrap_or_else(|_| {
            rtdb_keys::lineage::RowIids::new(self.0.snapshot.iids(table), rtdb_value::id::PlacementClass::Home)
        })
    }

    /// The placement this head folded: which shard owns each place.
    pub fn shard_placement(&self) -> &ShardPlacement {
        self.0.meta.shard_placement()
    }

    pub fn all_tables(&self) -> Result<Vec<TableRef>> {
        all_tables(&self.0)
    }

    pub async fn check_erasure_pending(&self, cut: Cut, tables: &[TableRef]) -> Result<()> {
        rtdb_fold_persisted::read::check_erasure_pending(&self.0, cut, tables).await
    }

    pub fn history_floor(&self) -> rtdb_value::timestamp::Timestamp {
        self.0.catalog.fold().read_floor()
    }

    pub fn has_label_history(&self) -> bool {
        self.0.meta.has_visibility_history()
    }

    pub async fn read(&self, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
        read(&self.0, cut, tables).await
    }

    pub async fn resident(&self, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
        resident(&self.0, cut, tables).await
    }
}

impl EraseBasis for CapturedHead {
    fn erase_position(&self) -> u64 {
        self.0.erase_position()
    }

    fn erase_masks(&self) -> std::sync::Arc<rtdb_fold_core::erasure::LineageErasures> {
        self.0.erase_masks()
    }
}

/// A database cut admitted by the cell's read law.
#[derive(Clone, Debug)]
pub struct DatabaseRead(Read);

impl From<Read> for DatabaseRead {
    fn from(read: Read) -> Self {
        Self(read)
    }
}

impl DatabaseRead {
    pub fn cut(&self) -> Cut {
        self.0.cut()
    }

    pub fn tx_basis(&self) -> Option<rtdb_value::position::TransactionKey> {
        self.0.tx_basis()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.contains_table(table)
    }

    pub fn with_system_time_cap(self, cap: Option<rtdb_value::timestamp::Timestamp>) -> Result<Self> {
        Ok(Self(self.0.with_system_time_cap(cap)?))
    }

    /// Retains the admitted read when passing it into an execution engine.
    pub fn engine_read(&self) -> &Read {
        &self.0
    }

    pub fn into_engine_read(self) -> Read {
        self.0
    }
}

impl EraseBasis for DatabaseRead {
    fn erase_position(&self) -> u64 {
        self.0.erase_position()
    }

    fn erase_masks(&self) -> std::sync::Arc<rtdb_fold_core::erasure::LineageErasures> {
        self.0.erase_masks()
    }
}

/// The most tables a read that cannot name its tables loads beyond those already resident.
const UNKNOWN_RESIDENCY_TABLES: usize = 64;

fn all_tables(head: &HeadState) -> Result<Vec<TableRef>> {
    let tables: Vec<TableRef> = head.catalog.tables().cloned().collect();
    within_residency(tables.iter().filter(|table| !head.catalog.is_resident(table)).count(), UNKNOWN_RESIDENCY_TABLES)?;
    Ok(tables)
}

fn within_residency(loading: usize, budget: usize) -> Result<()> {
    if loading <= budget { return Ok(()); }
    Err(crate::residency::ResidencyOverload::AwakeState.into_anomaly_with(
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `selector` resolves against `head`, refused `rtdb/basis-ahead` if `floor` exceeds the resolved point
/// and `rtdb/history-window` below `head`'s history floor.
/// `ReadPoint::Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<Cut> {
    let cut = select(head, storage, selector).await?;
    let floor = head.history_floor();
    rtdb_fold_persisted::read::within_floor(cut, floor)?;
    if let Some(cap) = selector.cap {
        rtdb_fold_persisted::read::within_floor(Cut { basis: cut.basis, system_time: cap }, floor)?;
    }
    Ok(cut)
}

async fn select(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<Cut> {
    let current = head.cut();
    let resolved = match selector.point {
        ReadPoint::Head | ReadPoint::Linearizable => current,
        ReadPoint::Exact(basis) => exact(head, storage, basis).await?,
        ReadPoint::AsOf(time) => {
            if time >= current.system_time {
                current
            } else {
                let position = storage.batch_at(head, time).await?;
                let position = head.surviving_position_at(position, time);
                exact(head, storage, Basis::new(current.basis.database_id(), position)).await?
            }
        }
    };
    if let Some(floor) = selector.floor {
        require_database_id(current, floor)?;
        if floor > resolved.basis {
            return Err(basis_ahead());
        }
    }
    Ok(resolved)
}

pub async fn exact(head: &CapturedHead, storage: &DatabaseFiles, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_database_id(current, basis)?;
    head.check_not_undone(basis.position())?;
    if basis > current.basis {
        if head.fold().meta.restores().iter().any(|restore| restore.at == basis.position())
            && basis.position() <= head.fold().catalog.at().0
        {
            let system_time = storage.recorded_time(head, basis.position()).await?.unwrap_or(rtdb_value::timestamp::Timestamp::MIN);
            return Ok(Cut { basis, system_time });
        }
        return Err(basis_ahead());
    }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: storage.batch_time(head, basis.position()).await? })
}

/// Stage 1 of staged capture (Pass J §3.1): resolves `selector` against `head` into a principal-free [`AdmittedCut`].
pub async fn admit(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<AdmittedCut> {
    let cut = resolve(head, storage, selector).await?;
    AdmittedCut::from_head(head.fold().clone(), cut, selector.cap)
}

/// Stage 2 of staged capture (Pass J §3.1): opens a principal-free [`DatabaseCapture`] at `admitted` for `tables`.
pub async fn open(admitted: &AdmittedCut, tables: &[TableRef], storage: &DatabaseFiles) -> Result<DatabaseCapture> {
    let read = rtdb_fold_persisted::read::open(admitted.head(), admitted.cut(), tables).await?;
    let read = match admitted.cap() {
        Some(cap) if read.tx_basis().is_some() => read.with_system_time_cap(Some(cap))?,
        _ => read,
    };
    Ok(DatabaseCapture::new(
        admitted.cut(),
        admitted.basis(),
        admitted.cap(),
        NonEmpty::single(Partition::whole(read)),
        Arc::clone(storage.engine_files()),
    ))
}

/// Opens a captured cut with the requested tables resident under the read law.
pub async fn read(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
    rtdb_fold_persisted::read::open(head, cut, tables).await.map(DatabaseRead::from)
}

/// `read`'s partition with `tables` resident.
async fn resident(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
    let resident = self::read(head, cut, tables).await?;
    // A head read is left uncapped, and this replaces a partition `with_wire_cut` capped even there.
    let cap = resident.tx_basis().map(|_| cut.system_time);
    resident.with_system_time_cap(cap)
}

fn require_database_id(head: Cut, basis: Basis) -> Result<()> {
    if basis.database_id() != head.basis.database_id() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_that_names_no_tables_is_refused_past_its_residency_budget() {
        within_residency(2, 2).unwrap();
        let refused = within_residency(3, 2).unwrap_err();
        assert_eq!(refused.code, "rtdb/overloaded-awake-state");
        assert_eq!(refused.category, rtdb_value::error::AnomalyCategory::Busy);
    }
}
