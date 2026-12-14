use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::{estimate_read_value_bytes, read_value};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_database::read_capture::CapturedHead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_database::read_files::DatabaseFiles;
use rtdb_observe::CatalogRows;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryHost, QueryOptions};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, labels::ReaderScope, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::prepare_query;

/// The head and storage that fund a read of role membership.
pub struct MembershipRead<'a> {
    pub head: &'a CapturedHead,
    pub cut: Cut,
    pub storage: &'a DatabaseFiles,
}

pub async fn role_memberships(
    system_database: &str,
    read: Option<MembershipRead<'_>>, memory: &Arc<MemoryBudget>, now: impl FnOnce() -> Timestamp,
    cancellation: &CancellationToken, owner: &CancellationToken,
) -> Result<CatalogRows<(String, String)>> {
    let empty = || Ok(CatalogRows::new(Vec::new(), memory.reserve(0)?));
    let Some(MembershipRead { head, cut, storage }) = read else { return empty(); };
    let memberships = TableRef::new("xt", "role_membership");
    let read = head.read(cut, std::slice::from_ref(&memberships)).await?;
    if !read.contains_table(&memberships) { return empty(); }
    let catalog = CatalogSnapshot::new(system_database, BTreeMap::from([(system_database.to_owned(), DatabaseSnapshot::new(vec![read.into_engine_read()], Arc::clone(storage.engine_files()), rtdb_query::open_source))]))?;
    let settings = rtdb_query::ReadSettings::at(now(), "UTC", ReaderScope::Unrestricted);
    let context = QueryContext::hosted(catalog, QueryHost::detached(), rtdb_query::Observation::unobserved(), settings, Arc::clone(memory), QueryOptions::default(), cancellation, owner)?;
    let mut cursor = prepare_query("SELECT \"user\", \"role\" FROM xt.role_membership", &context, &Default::default())?
        .execute(context, Vec::new()).await?;
    let mut rows = Vec::new();
    let mut reservations = Vec::<Arc<MemoryReservation>>::new();
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.as_record_batch();
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            let mut bound = std::mem::size_of::<(String, String)>() * 4 + std::mem::size_of::<Arc<MemoryReservation>>() * 4;
            for column in 0..2 { bound = bound.checked_add(estimate_read_value_bytes(schema.field(column), batch.column(column).as_ref(), row)?).ok_or_else(|| Anomaly::from_code(crate::errors::ROLE_ALLOCATION, "Role membership allocation exceeds addressable memory"))?; }
            let reservation = memory.reserve(bound)?;
            let user = read_value(schema.field(0), batch.column(0).as_ref(), row)?;
            let role = read_value(schema.field(1), batch.column(1).as_ref(), row)?;
            let (Value::Utf8(user), Value::Utf8(role)) = (user, role) else { return Err(Anomaly::from_code(crate::errors::ROLE_SCHEMA, "Role membership contains non-string values")); };
            rows.push((user, role)); reservations.push(reservation);
        }
    }
    Ok(CatalogRows::new(rows, Arc::new(reservations)))
}
