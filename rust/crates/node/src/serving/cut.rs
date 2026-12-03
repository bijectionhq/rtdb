use std::{cell::RefCell, collections::BTreeSet, sync::Arc};

use rtdb_index::{Snapshot, head::{Cut, HeadState}};
use rtdb_plan::{Catalog, QualifiedTable, TableBinding};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, OverloadCause, Result, TableRef, Timestamp, rtdb_v1::{At, Basis}};

use super::QueryHead;

/// The tables a read scans, which its snapshot makes resident.
#[derive(Clone, Debug)]
pub enum Reads {
    Tables(Vec<TableRef>),
    /// SQL against `database`: the tables binding it looks up.
    Sql { database: String, sql: String },
    /// The statements are not known when the snapshot is cut: every table, refused as overloaded once more than
    /// [`UNKNOWN_RESIDENCY_TABLES`] of them would have to be loaded.
    Unknown,
}

impl Reads {
    fn tables(&self, head: &HeadState) -> Result<Vec<TableRef>> {
        match self {
            Self::Tables(tables) => Ok(tables.clone()),
            Self::Sql { database, sql } => named_tables(&head.snapshot, database, sql),
            Self::Unknown => {
                let tables: Vec<TableRef> = head.catalog.tables().cloned().collect();
                within_residency(tables.iter().filter(|table| !head.catalog.is_resident(table)).count(), UNKNOWN_RESIDENCY_TABLES)?;
                Ok(tables)
            }
        }
    }

    /// The tables the read names, or `None` where it names none up front.
    fn named(&self, head: &HeadState) -> Result<Option<Vec<TableRef>>> {
        match self {
            Self::Tables(tables) => Ok(Some(tables.clone())),
            Self::Sql { database, sql } => named_tables(&head.snapshot, database, sql).map(Some),
            Self::Unknown => Ok(None),
        }
    }
}

/// The most tables a read that cannot name its tables loads beyond those already resident.
pub const UNKNOWN_RESIDENCY_TABLES: usize = 64;

fn within_residency(loading: usize, budget: usize) -> Result<()> {
    if loading <= budget { return Ok(()); }
    Err(Anomaly::overloaded_with(OverloadCause::AwakeState,
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `at` selects against `head`. `Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &HeadState, storage: &Arc<BufferPool>, at: At) -> Result<Cut> {
    let current = head.cut();
    match at {
        At::Latest | At::Linearizable => Ok(current),
        At::AtLeast(basis) => {
            require_incarnation(current, basis)?;
            if basis > current.basis { return Err(basis_ahead()); }
            Ok(current)
        }
        At::Exactly(basis) => exact(head, storage, basis).await,
        At::AsOf(time) => {
            let position = super::reads::batch_at(head, storage, time).await?;
            exact(head, storage, Basis::new(current.basis.incarnation(), position)).await
        }
    }
}

pub async fn exact(head: &HeadState, storage: &Arc<BufferPool>, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_incarnation(current, basis)?;
    if basis > current.basis { return Err(basis_ahead()); }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: super::reads::batch_time(head, storage, basis.position()).await? })
}

/// Refuses `cut` when its system time is earlier than the database's history `floor`, the oldest system time from
/// which its files still hold every version. The history window is not a gate of its own: a cut inside the window but
/// below the floor would be served from versions compaction may already have dropped.
pub fn within_history(cut: Cut, floor: Timestamp) -> Result<()> {
    if cut.system_time >= floor {
        return Ok(());
    }
    Err(Anomaly::incorrect("rtdb/history-window",
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into()))
}

/// Refuses `cut` below `head` when a table `reads` names, or any table where it names none, has a definition, or a
/// revoked custody group covering it, newer than the cut: a read is served under the head's definitions, not the cut's.
pub fn within_definitions(head: &HeadState, cut: Cut, reads: &Reads) -> Result<()> {
    if cut == head.cut() { return Ok(()); }
    within_definitions_of(head, cut, reads.named(head)?.as_deref())
}

fn within_definitions_of(head: &HeadState, cut: Cut, tables: Option<&[TableRef]>) -> Result<()> {
    let meta = &*head.meta;
    let current = head.cut().basis;
    let defined = meta.tables(cut.basis).chain(meta.tables(current))
        .filter_map(|(table, _)| Some((table, meta.defined_at(table)?)));
    // Only revocation is positional here: a group created after the cut places nothing the cut can read.
    let revoked = meta.custody_revocations().filter(|(_, revoked)| *revoked > cut.basis).flat_map(move |(group, revoked)| {
        meta.custody_placements(current).filter(move |entry| entry.group == group)
            .filter_map(|entry| entry.occurrence).map(move |occurrence| (&occurrence.target.table, revoked))
    });
    let newest = defined.chain(revoked)
        .filter(|(table, at)| *at > cut.basis && tables.is_none_or(|tables| tables.contains(table)))
        .max_by_key(|(_, at)| *at);
    let Some((table, at)) = newest else { return Ok(()) };
    Err(Anomaly::incorrect("rtdb/history-definition-changed",
        format!("The definition of {table} changed after the read's cut; the earliest readable position is {}", at.position()))
        .with_context("table", table.to_string().into())
        .with_context("earliest-position", at.position().into()))
}

/// The head's snapshot with the files of the tables `reads` scans, capped at the cut's system time below the head.
pub async fn snapshot(head: &HeadState, cut: Cut, reads: &Reads) -> Result<Snapshot> {
    let snapshot = head.make_resident(&reads.tables(head)?).await?.snapshot;
    if cut == head.cut() { return Ok(snapshot); }
    snapshot.with_system_time_cap(Some(cut.system_time))
}

/// `read`'s partition with `tables` resident.
pub async fn resident(read: &QueryHead, tables: &[TableRef]) -> Result<Snapshot> {
    if let Some(lease) = &read.root_lease {
        lease.check().await?;
    }
    if read.cut != read.head.cut() {
        within_definitions_of(&read.head, read.cut, Some(tables))?;
    }
    let snapshot = snapshot(&read.head, read.cut, &Reads::Tables(tables.to_vec())).await?;
    // `snapshot` leaves a head read uncapped, and this replaces a partition `with_wire_cut` capped even there.
    let cap = snapshot.tx_basis().map(|_| read.cut.system_time);
    snapshot.with_system_time_cap(cap)
}

/// The statement residency of a query context that captured only `database`, read against one head.
pub struct HeadResidency {
    read: QueryHead,
    database: String,
}

impl HeadResidency {
    pub fn new(read: QueryHead, database: impl Into<String>) -> Self {
        Self { read, database: database.into() }
    }
}

#[async_trait::async_trait]
impl rtdb_query::StatementResidency for HeadResidency {
    async fn resident(&self, database: &str, tables: &[TableRef]) -> Result<Vec<Snapshot>> {
        if database != self.database {
            return Err(Anomaly::fault("rtdb/head-residency", "The statement scans a database its context did not capture"));
        }
        Ok(vec![resident(&self.read, tables).await?])
    }
}

/// The stored tables binding `sql` looks up; a statement that does not bind fails with its bind error.
fn named_tables(snapshot: &Snapshot, database: &str, sql: &str) -> Result<Vec<TableRef>> {
    let catalog = Lookups { snapshot, database, named: RefCell::default() };
    for statement in rtdb_sql::parse(sql)? {
        statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?;
    }
    Ok(catalog.named.into_inner().into_iter().collect())
}

struct Lookups<'a> {
    snapshot: &'a Snapshot,
    database: &'a str,
    named: RefCell<BTreeSet<TableRef>>,
}

impl Lookups<'_> {
    fn binding(&self, name: QualifiedTable) -> TableBinding {
        let columns = self.snapshot.column_types(&name.table);
        let oid = self.snapshot.table_entry(&name.table).map(|entry| entry.oid as i32);
        TableBinding { name, oid, columns }
    }
}

impl Catalog for Lookups<'_> {
    fn default_database(&self) -> &str { self.database }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.database.to_owned()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.database || !self.snapshot.contains_table(&name.table) { return Ok(None); }
        self.named.borrow_mut().insert(name.table.clone());
        Ok(Some(self.binding(name.clone())))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.database { return Ok(Vec::new()); }
        Ok(self.snapshot.tables().into_iter()
            .map(|table| self.binding(QualifiedTable { database: database.to_owned(), table }))
            .collect())
    }
}

fn require_incarnation(head: Cut, basis: Basis) -> Result<()> {
    if basis.incarnation() != head.basis.incarnation() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation"));
    }
    Ok(())
}

pub(crate) fn basis_ahead() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/basis-ahead", "The requested basis has not applied")
        .with_kind(AnomalyKind::BasisAhead)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_index::{catalog::PageCache, fold_meta::FoldMeta, head::HeadState};
    use rtdb_storage::{MemoryStore, ObjectStore, reclaim::names::legacy_incarnation};


    use rtdb_index::head::Cut;
    use rtdb_types::{Timestamp, rtdb_v1::Basis};

    use super::{Reads, snapshot, within_history, within_residency};

    #[test]
    fn a_cut_is_readable_from_the_history_floor_on() {
        let cut = |time| Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(time) };
        within_history(cut(500), Timestamp(500)).unwrap();
        within_history(cut(10), Timestamp::MIN).unwrap();
        let refused = within_history(cut(499), Timestamp(500)).unwrap_err();
        assert_eq!(refused.code, "rtdb/history-window");
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Incorrect);
        assert_eq!(refused.context["earliest-system-time"], 500);
    }

    #[test]
    fn a_read_that_names_no_tables_is_refused_past_its_residency_budget() {
        within_residency(2, 2).unwrap();
        let refused = within_residency(3, 2).unwrap_err();
        assert_eq!(refused.code, "rtdb/overloaded-awake-state");
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Busy);
    }

    #[tokio::test]
    async fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(legacy_incarnation(uuid::Uuid::from_bytes([7; 16])), FoldMeta::new([7; 16]), &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default());
        let reads = Reads::Sql { database: "xtdb".into(), sql: "SELECT * FROM missing".into() };
        assert!(snapshot(&head, head.cut(), &reads).await.is_err());
    }
}
