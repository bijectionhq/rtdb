#![allow(dead_code)]

use std::sync::Arc;
use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use rtdb_eval::Parameters;
use rtdb_lang::{
    DeclaredLocale, EmptyCatalogNames, EvalContext, NeverCancelled, ServerIdentity, SessionEnv,
    StatementInstant,
};
use rtdb_plan::{Expr, Schema};
use {rtdb_value::error::Result, rtdb_storage_encoding::{instant_text::Instant, value::Value, zone::ZoneId}};

pub struct TestEval<'a> {
    pub ctx: EvalContext<'a>,
    pub params: Parameters<'a>,
}

impl<'a> TestEval<'a> {
    pub fn with_parameters(mut self, params: Parameters<'a>) -> Self {
        self.params = params;
        self
    }
}

pub fn evaluate(expr: &Expr, schema: &Schema, row: &[Value], eval: &TestEval<'_>) -> Result<Value> {
    rtdb_eval::evaluate(expr, schema, row, &eval.params, &eval.ctx)
}

pub async fn evaluate_async(
    expr: &Expr,
    schema: &Schema,
    row: &[Value],
    eval: &TestEval<'_>,
) -> Result<Value> {
    evaluate(expr, schema, row, eval)
}

pub async fn evaluate_projection(
    prepared: rtdb_plan::PreparedStatement,
    effects: &rtdb_effects::Effects,
) -> Result<(rtdb_storage_encoding::logical::LogicalType, Value)> {
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, PreparedQuery, QueryContext, QueryHost, QueryOptions, ReadSettings};
    let database = DatabaseSnapshot::without_partitions(
        Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, effects.monotonic().clone())),
        rtdb_query::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), database)]))?;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let memory = MemoryBudget::new(64 << 20);
    let context = QueryContext::hosted(catalog, QueryHost::of_effects(effects), Observation::unobserved(),
        ReadSettings::at(rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_query::Asker::in_public(Some("xtdb")), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), Arc::clone(&memory), QueryOptions::default(),
        &cancellation, &cancellation)?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
    let data_type = cursor.runtime_schema().fields()[0].data_type.clone();
    let page = cursor.next_batch().await?.expect("one projected row");
    let batch = page.as_record_batch();
    let value = rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)?;
    assert!(cursor.next_batch().await?.is_none());
    Ok((data_type, value))
}

pub struct TestEnv {
    _session_budget: Arc<MemoryBudget>,
    pub session: Arc<SessionEnv>,
    stmt_budget: Arc<MemoryBudget>,
    pub scope: AllocationScope,
    pub instant: StatementInstant,
    pub effects: Option<rtdb_effects::Effects>,
}

impl TestEnv {
    pub fn utc() -> Self {
        Self::in_timezone("UTC")
    }

    pub fn in_timezone(timezone: &str) -> Self {
        let session_budget = MemoryBudget::new(32 << 20);
        let zone = ZoneId::parse(timezone).unwrap_or_else(|_| ZoneId::utc());
        let session = SessionEnv::new(
            zone,
            DeclaredLocale::root(),
            rtdb_lang::Asker::in_public(Some("xtdb")),
            "xtdb",
            ServerIdentity::current(),
            &session_budget,
        )
        .unwrap();
        let stmt_budget = MemoryBudget::new(64 << 20);
        let scope = AllocationScope::new(&stmt_budget).unwrap();
        Self {
            _session_budget: session_budget,
            session,
            stmt_budget,
            scope,
            instant: StatementInstant::pinned(Instant::default()),
            effects: None,
        }
    }

    pub fn with_instant(mut self, instant: Instant) -> Self {
        self.instant = StatementInstant::pinned(instant);
        self
    }

    pub fn with_effects(mut self, effects: rtdb_effects::Effects) -> Self {
        self.effects = Some(effects);
        self
    }

    pub fn eval(&self) -> TestEval<'_> {
        self.eval_with_scope(&self.scope)
    }

    pub fn eval_with_scope<'a>(&'a self, scope: &'a AllocationScope) -> TestEval<'a> {
        let entropy = self.effects.as_ref().map(|e| e.entropy().as_ref());
        let ctx = self.session.eval_context(
            self.instant,
            &self.stmt_budget,
            scope,
            &NeverCancelled,
            &EmptyCatalogNames,
            entropy,
        );
        TestEval {
            ctx,
            params: Parameters::Values(&[]),
        }
    }
}
