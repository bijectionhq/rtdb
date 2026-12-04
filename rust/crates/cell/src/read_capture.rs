use std::sync::Arc;

use rtdb_fold::{HeadState, persisted::basis_ahead, read::Read};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{
    Anomaly, AnomalyCategory, OverloadCause, Result, TableRef,
    applied_cut::Cut,
    rtdb_v1::{At, Basis},
};

/// Refuses `rtdb/erasure-pending` where a table the read scans was erased after `selected` by an erase the read's masks
/// do not yet hold, while a file or the live index may still hold the rows it erased: a cut before the erase would
/// read them back. Once its ledger entry is written and read, the masks hide those rows at every cut, the erase's
/// own included, so a read below it is served before its rewrite runs. It is retryable, since the entry is written
/// before the erase is acknowledged.
pub async fn require_erasures_masked(head: &HeadState, selected: Cut, tables: impl IntoIterator<Item = TableRef>) -> Result<()> {
    let masks = head.snapshot.lineage_erasures();
    for table in tables {
        let Some(erase) = head.catalog.last_erase(&table).filter(|erase| erase.0 > selected.basis.position()) else { continue };
        if masks.hold_erase_at(head.meta.lineage().ancestors(), erase.0) { continue; }
        let mut live = head.live().table_segments(&table);
        if head.catalog.tries(&table).await?.tainted().any(|tainted| tainted)
            || live.try_fold(false, |held, segment| Ok::<_, Anomaly>(held || segment.holds_erase()?))?
        {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending",
                format!("Table {table} was erased after the read's cut by an erase whose ledger entry the read does not hold yet")));
        }
    }
    Ok(())
}

/// The most tables a read that cannot name its tables loads beyond those already resident.
const UNKNOWN_RESIDENCY_TABLES: usize = 64;

pub fn all_tables(head: &HeadState) -> Result<Vec<TableRef>> {
    let tables: Vec<TableRef> = head.catalog.tables().cloned().collect();
    within_residency(tables.iter().filter(|table| !head.catalog.is_resident(table)).count(), UNKNOWN_RESIDENCY_TABLES)?;
    Ok(tables)
}

fn within_residency(loading: usize, budget: usize) -> Result<()> {
    if loading <= budget { return Ok(()); }
    Err(Anomaly::overloaded_with(OverloadCause::AwakeState,
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `at` selects against `head`, refused `rtdb/history-window` below its floor.
/// `Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &HeadState, storage: &Arc<BufferPool>, at: At) -> Result<Cut> {
    let cut = select(head, storage, at).await?;
    rtdb_fold::read::within_floor(cut, head.catalog.fold().read_floor())?;
    Ok(cut)
}

async fn select(head: &HeadState, storage: &Arc<BufferPool>, at: At) -> Result<Cut> {
    let current = head.cut();
    match at {
        At::Latest | At::Linearizable => Ok(current),
        At::AtLeast(basis) => {
            require_database_id(current, basis)?;
            if basis > current.basis { return Err(basis_ahead()); }
            Ok(current)
        }
        At::Exactly(basis) => exact(head, storage, basis).await,
        At::AsOf(time) => {
            let position = rtdb_fold::persisted::batch_at(head, storage, time).await?;
            exact(head, storage, Basis::new(current.basis.database_id(), position)).await
        }
    }
}

pub async fn exact(head: &HeadState, storage: &Arc<BufferPool>, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_database_id(current, basis)?;
    if basis > current.basis { return Err(basis_ahead()); }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: rtdb_fold::persisted::batch_time(head, storage, basis.position()).await? })
}

/// Opens a captured cut with the requested tables resident.
pub async fn read(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<Read> {
    rtdb_fold::read::read(&head.make_resident(tables).await?, None, cut)
}

/// `read`'s partition with `tables` resident.
pub async fn resident(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<Read> {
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
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Busy);
    }
}
