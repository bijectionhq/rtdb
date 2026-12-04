use std::sync::Arc;

use rtdb_plan::Relation;
use rtdb_query_operators::{TableStatistics, order_joins};
use rtdb_types::{Result, TableRef};

#[cfg(test)]
mod decorrelate_tests;

fn persisted(table: &TableRef) -> bool {
    !crate::inspection::is_inspection(table) && rtdb_query_operators::system::definition(table).is_none()
}

pub(crate) fn prepare(relation: Arc<Relation>) -> Result<Arc<Relation>> {
    rtdb_query_operators::prepare(relation, decorrelates(), persisted)
}

pub(crate) fn prepare_with_statistics(relation: Arc<Relation>, statistics: &mut dyn TableStatistics) -> Result<Arc<Relation>> {
    order_joins(prepare(relation)?, statistics)
}

#[cfg(test)]
thread_local! {
    /// Whether `prepare` rewrites applies into joins, so that a test can run one plan both ways.
    static DECORRELATES: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

#[cfg(test)]
fn decorrelates() -> bool { DECORRELATES.with(std::cell::Cell::get) }

#[cfg(not(test))]
fn decorrelates() -> bool { true }
