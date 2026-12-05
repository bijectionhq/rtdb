use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use rtdb_plan::{Catalog, QualifiedTable, Relation, TableBinding};
use {rtdb_value::{error::{Anomaly, Result}, logical::LogicalType}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use crate::{PrepareOptions, StaticMutation};

// Static planning sees the database name and a fixed empty catalog, even for PATCH.
// The resolver uses the ordered transaction snapshot when it applies the patch.
struct SubmissionCatalog<'a>(&'a str);
impl Catalog for SubmissionCatalog<'_> {
    fn default_database(&self) -> &str { self.0 }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.0.to_owned()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
    fn transaction_scoped(&self) -> bool { true }
}

/// One prepared statement's source and most recently used static submission plan.
#[derive(Clone)]
pub struct PreparedDml(Arc<PreparedDmlData>);

struct PreparedDmlData {
    source: String,
    plan: Mutex<Option<Arc<CachedStaticMutation>>>,
    reservation: Arc<MemoryReservation>,
}

pub struct CachedStaticMutation {
    options: PrepareOptions,
    mutation: StaticMutation,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<str> for PreparedDml {
    fn as_ref(&self) -> &str { &self.0.source }
}

impl PreparedDml {
    pub fn new(source: &str, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let reservation = memory.try_reserve(source.len().checked_add(512)?)?;
        Some(Self(Arc::new(PreparedDmlData {
            source: source.to_owned(),
            plan: Mutex::new(None),
            reservation,
        })))
    }

    pub fn cached(
        &self, sql_options: &PrepareOptions, timezone: &str, physical_types: &[LogicalType], database: &str,
    ) -> Option<Arc<CachedStaticMutation>> {
        let cached = self.0.plan.lock().expect("prepared DML plan lock poisoned").clone()?;
        let PrepareOptions { search_path, parameter_types, default_timezone, generate_series_end_exclusive } = &cached.options;
        let matches = cached.mutation.table.database == database
            && search_path == &sql_options.search_path
            && default_timezone == timezone
            && *generate_series_end_exclusive == sql_options.generate_series_end_exclusive
            && parameter_types.len() == physical_types.len()
            && parameter_types.iter().zip(physical_types.iter().map(rtdb_columnar::execution_type).enumerate())
                .all(|((&index, ty), (position, actual))| index == position && *ty == actual);
        matches.then_some(cached)
    }

    pub fn expand<T>(
        &self, submission: &StaticSubmission<'_>, memory: &Arc<MemoryBudget>,
        bind_memory: &Arc<MemoryBudget>, expand: impl FnOnce(&StaticMutation) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        if let Some(cached) = self.cached(submission.sql_options, submission.timezone, submission.physical_types, submission.database) {
            return expand(&cached.mutation);
        }
        submission.expand_with(self.as_ref(), Some(self), memory, bind_memory, expand)
    }

    fn remember(&self, options: PrepareOptions, mutation: StaticMutation) {
        let Ok(bytes) = static_plan_bytes(&options, &mutation) else { return; };
        let Some(reservation) = self.0.reservation.budget().try_reserve(bytes) else { return; };
        let entry = Arc::new(CachedStaticMutation { options, mutation, _reservation: reservation });
        *self.0.plan.lock().expect("prepared DML plan lock poisoned") = Some(entry);
    }
}

pub struct StaticSubmission<'a> {
    pub database: &'a str,
    pub timezone: &'a str,
    pub sql_options: &'a PrepareOptions,
    pub physical_types: &'a [LogicalType],
}

impl StaticSubmission<'_> {
    pub fn expand<T>(
        &self, sql: &str, memory: &Arc<MemoryBudget>, bind_memory: &Arc<MemoryBudget>,
        expand: impl FnOnce(&StaticMutation) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        self.expand_with(sql, None, memory, bind_memory, expand)
    }

    fn expand_with<T>(
        &self, sql: &str, prepared: Option<&PreparedDml>, memory: &Arc<MemoryBudget>,
        bind_memory: &Arc<MemoryBudget>, expand: impl FnOnce(&StaticMutation) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let syntax = memory.reserve(crate::statement_syntax_estimate(sql.len()).ok_or_else(overflow)?)?;
        let prepare = PrepareOptions {
            parameter_types: self.physical_types.iter().map(rtdb_columnar::execution_type).enumerate().collect(),
            default_timezone: self.timezone.to_owned(),
            ..self.sql_options.clone()
        };
        let Some(plan) = crate::prepare_static_in(sql, &SubmissionCatalog(self.database), &prepare, bind_memory)? else {
            return Ok(None);
        };
        if needs_resolver(&plan.input) || plan.valid_time().expressions().into_iter().any(resolve_only) {
            return Ok(None);
        }
        let expanded = expand(&plan)?;
        if expanded.is_some() && let Some(prepared) = prepared {
            drop(syntax);
            prepared.remember(prepare, plan);
        }
        Ok(expanded)
    }
}

fn resolve_only(expr: &rtdb_plan::Expr) -> bool {
    expr.requires_current_time() || expr.is_volatile() || rtdb_expr::requires_pg_catalog(expr)
}

fn needs_resolver(input: &Relation) -> bool {
    input.expressions().into_iter().any(resolve_only) || input.children().iter().any(|input| needs_resolver(input))
}

fn static_plan_bytes(options: &PrepareOptions, mutation: &StaticMutation) -> Result<usize> {
    let mut bytes = rtdb_plan::relation_allocation_bound(&mutation.input)?
        .checked_add(options.default_timezone.capacity()).and_then(|bytes| bytes.checked_add(1024))
        .ok_or_else(overflow)?;
    let table = &mutation.table;
    for name in options.search_path.iter().chain([&table.database, &table.table.schema, &table.table.table]) {
        bytes = bytes.checked_add(name.capacity()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(overflow)?;
    }
    for ty in options.parameter_types.values() {
        bytes = bytes.checked_add(ty.retained_bytes()?).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?;
    }
    for expr in mutation.valid_time().expressions() {
        bytes = bytes.checked_add(rtdb_plan::expression_allocation_bound(expr)?).ok_or_else(overflow)?;
    }
    Ok(bytes)
}

fn overflow() -> Anomaly { Anomaly::incorrect("rtdb.tx/allocation-overflow", "Static transaction allocation exceeds address space").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded) }
