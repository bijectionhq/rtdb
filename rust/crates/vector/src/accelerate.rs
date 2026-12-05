use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::{BinaryOp, Expr};
use rtdb_query::{CatalogSnapshot, QueryContext, QueryOptions, IndexAccess, IndexAsk, IndexSupport, Narrowing, ScanRequest};
use rtdb_query_scan::CandidateIids;
use rtdb_value::{error::Result, value::Value};

use crate::{
    definition::{self, CatalogDefinition, VectorDefinition},
    rows::{Partition, UnitProbe},
    shortlist::{Budget, Cut, Round, Shortlist, declined},
};

/// Narrows a nearest-neighbour scan to the shortlist of an approximate index (vector.allium: ApproximateRead).
/// The scan resolves and filters every candidate at its cut and the query reranks them on their full-precision vectors,
/// so erased, deleted and superseded versions never reach a result.
/// The scan takes the exact route whenever this declines: no definition, a temporal range, an IID scope small enough to rank exactly,
/// a frontier above `max_uncovered_bytes`, or more than `max_candidates` before enough rows pass the filter.
pub struct VectorAccelerator {
    pub max_uncovered_bytes: i64,
    pub max_candidates: usize,
    pub exact_scope: usize,
}

impl Default for VectorAccelerator {
    fn default() -> Self {
        let budget = Budget::default();
        Self { max_uncovered_bytes: budget.max_uncovered_bytes, max_candidates: budget.max_candidates, exact_scope: 4_096 }
    }
}

/// What the scan asked of the approximate route.
struct Asked { definition: CatalogDefinition, probe: UnitProbe, limit: usize }

#[async_trait]
impl IndexAccess for VectorAccelerator {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Nearest { .. } => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        let IndexAsk::Nearest { column, probe, limit } = ask else { return Ok(None); };
        let result = async {
            let Some(asked) = self.asked(&request, column, probe, limit).await? else { return Ok(None); };
            self.shortlist(&request, asked).await
        }.await;
        match result {
            Err(error) if declined(&error) => Ok(None),
            result => Ok(result?.map(Narrowing::Candidates)),
        }
    }
}

impl VectorAccelerator {
    async fn shortlist(&self, request: &ScanRequest<'_>, asked: Asked) -> Result<Option<CandidateIids>> {
        let scope = request.iid_scope();
        if scope.is_some_and(|scope| scope.len() <= self.exact_scope.max(asked.limit)) { return Ok(None); }
        let partition = partition_filter(request, &asked.definition).await?;
        let cut = Cut { snapshot: request.snapshot, storage: request.storage, memory: request.memory, cancellation: request.cancellation, bounds: request.bounds };
        let budget = Budget { max_uncovered_bytes: self.max_uncovered_bytes, max_candidates: self.max_candidates };
        let Some(mut shortlist) = Shortlist::open(cut, &asked.definition, asked.probe, asked.limit, partition, scope, budget).await? else { return Ok(None) };
        loop {
            let Some(Round { candidates, complete }) = shortlist.round(cut, scope).await? else { return Ok(None) };
            let Some(visible) = request.verifier.retain_visible(&candidates).await? else { return Ok(Some(candidates)) };
            if visible.len() >= asked.limit || complete { return Ok(Some(visible)); }
            // Too few candidates passed the filter: widen the probe and the shortlist until it is satisfied or the budget is spent.
            if !shortlist.widen() { return Ok(None); }
        }
    }

    async fn asked(&self, request: &ScanRequest<'_>, column: &str, probe: &Expr, limit: &Expr) -> Result<Option<Asked>> {
        let (Some(probe), Some(limit)) = (request.constants.constant(probe).await?, request.constants.constant(limit).await?) else { return Ok(None) };
        let Some(limit) = row_count(&limit) else { return Ok(None) };
        let table = &request.scan.table.name.table;
        let definition = definition::declared_definition_for(request, table, column).await?;
        let Some(definition) = definition else { return Ok(None) };
        let Some(probe) = UnitProbe::from_value(&probe, definition.dimensions, request.memory)? else { return Ok(None) };
        Ok(Some(Asked { definition, probe, limit }))
    }
}

/// The partition every eligible row shares, where the scan fixes each partition column by equality to a constant.
async fn partition_filter(request: &ScanRequest<'_>, definition: &VectorDefinition) -> Result<Option<Partition>> {
    if definition.partition.is_empty() { return Ok(Some(Partition::whole())); }
    let scan = request.scan;
    let mut equalities = Vec::new();
    for predicate in &scan.predicates { conjuncts(predicate, &mut |expression| {
        if let Expr::Binary { op: BinaryOp::Eq, left, right } = expression {
            let column = |side: &Expr| match side {
                Expr::Column { id, .. } => scan.columns.iter().find(|field| field.id == *id).map(|field| field.name.as_str()),
                _ => None,
            };
            let binding = column(left).map(|name| (name, right.as_ref()))
                .or_else(|| column(right).map(|name| (name, left.as_ref())));
            if let Some((name, operand)) = binding
                && definition.partition.iter().any(|column| column == name)
            {
                equalities.push((name, operand));
            }
        }
    }); }
    let mut fixed = BTreeMap::new();
    for (name, expression) in equalities {
        if fixed.contains_key(name) { continue; }
        if let Some(value) = request.constants.constant(expression).await? { fixed.insert(name, value); }
    }
    let mut parts = Vec::with_capacity(definition.partition.len());
    for column in &definition.partition {
        let Some(value) = fixed.remove(column.as_str()) else { return Ok(None) };
        if matches!(value, Value::Null | Value::Undefined) { return Ok(None); }
        parts.push(Some(std::borrow::Cow::Owned(value)));
    }
    Ok(Partition::try_of(parts))
}

fn conjuncts<'a>(expression: &'a Expr, visit: &mut impl FnMut(&'a Expr)) {
    match expression {
        Expr::Binary { op: BinaryOp::And, left, right } => { conjuncts(left, visit); conjuncts(right, visit); }
        expression => visit(expression),
    }
}

fn row_count(value: &Value) -> Option<usize> {
    let count = match value {
        Value::I8(value) => i64::from(*value), Value::I16(value) => i64::from(*value), Value::I32(value) => i64::from(*value),
        Value::I64(value) => *value, Value::U8(value) => i64::from(*value), Value::U16(value) => i64::from(*value),
        Value::U32(value) => i64::from(*value), Value::U64(value) => i64::try_from(*value).ok()?,
        _ => return None,
    };
    usize::try_from(count).ok().filter(|count| *count > 0)
}
