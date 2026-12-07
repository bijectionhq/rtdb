use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::derived::{BuiltDerived, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};
use rtdb_format::{SystemColumn, derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern}};
use rtdb_plan::{AccessClaim, BinaryOp, ClaimContext, ClaimProvider, ClaimShape, Expr};
use rtdb_query::{Decline, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, value::Value};
use tokio_util::sync::CancellationToken;

pub const ORDERED_KIND: KindId = KindId::literal("ordered-index");
pub const ORDERED_FORMAT: FormatGeneration = FormatGeneration::new(16).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: ORDERED_KIND,
    format: ORDERED_FORMAT,
    owner: OwnerPolicy::Trie,
};

pub struct OrderedSpecCodec;

impl IndexSpec for OrderedSpecCodec {
    fn kind(&self) -> KindId { ORDERED_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if !(1..=16).contains(&columns.len())
            || columns.iter().collect::<BTreeSet<_>>().len() != columns.len()
            || columns.iter().any(|col| SystemColumn::is_reserved_name(col) && col != "_id")
        {
            return Err(Anomaly::incorrect("rtdb.ordered-index/invalid-columns", "An ordered index requires 1 to 16 distinct stored columns"));
        }
        if !partition_columns.is_empty() {
            return Err(Anomaly::incorrect("rtdb.ordered-index/invalid-partition", "An ordered index does not support partition columns"));
        }
        if let Some((unknown, _)) = options.iter().next() {
            return Err(Anomaly::incorrect("rtdb.ordered-index/unknown-option", format!("Unknown ordered index option: {unknown}")));
        }
        Ok(vec![1])
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        if spec != [1] {
            return Err(Anomaly::incorrect("rtdb.ordered-index/invalid-spec", "Malformed ordered index specification"));
        }
        Ok(BTreeMap::new())
    }
}

pub struct OrderedClaimProvider;

impl ClaimProvider for OrderedClaimProvider {
    fn kind(&self) -> KindId { ORDERED_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in context.declarations {
            if declaration.kind != ORDERED_KIND || declaration.table != context.table.name.table {
                continue;
            }
            let Some(lead) = declaration.columns.first() else { continue; };
            if let Some([first, ..]) = context.order_by
                && let Expr::Column { name: col_name, .. } = &first.expr
                && col_name == lead
            {
                claims.push(AccessClaim {
                    kind: ORDERED_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Ordered {
                        order_key: first.expr.clone(),
                        descending: first.descending,
                        nulls_first: first.nulls_first,
                    },
                    cost: 12,
                    payload: Vec::new(),
                });
            }
            if context.predicates.iter().any(|predicate| matches_ordered_predicate(predicate, lead)) {
                claims.push(AccessClaim {
                    kind: ORDERED_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 30,
                    payload: Vec::new(),
                });
            }
        }
        claims
    }
}

fn matches_ordered_predicate(expr: &Expr, column: &str) -> bool {
    match expr {
        Expr::Binary { op: BinaryOp::And, left, right } => {
            matches_ordered_predicate(left, column) || matches_ordered_predicate(right, column)
        }
        Expr::Binary { op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq, left, right } => {
            (matches!(left.as_ref(), Expr::Column { name, .. } if name == column)
                && matches!(right.as_ref(), Expr::Literal(_) | Expr::Parameter { .. }))
                || (matches!(right.as_ref(), Expr::Column { name, .. } if name == column)
                    && matches!(left.as_ref(), Expr::Literal(_) | Expr::Parameter { .. }))
        }
        _ => false,
    }
}

pub struct OrderedReader;

#[async_trait]
impl IndexReader for OrderedReader {
    fn kind(&self) -> KindId { ORDERED_KIND }

    async fn read(
        &self,
        _claim: &AccessClaim,
        declaration: &IndexDeclaration,
        _partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let _ = OrderedSpecCodec.render(&declaration.spec)?;
        Ok(ReadOutcome::Decline(Decline::NotCovered))
    }
}

pub struct OrderedDerivedBuilder;

#[async_trait]
impl DerivedBuilder for OrderedDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &CancellationToken,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::incorrect("rtdb.ordered-index/missing-declaration", "Ordered index builder requires an index declaration")
        })?;
        let _ = OrderedSpecCodec.render(&declaration.spec)?;
        if cancellation.is_cancelled() {
            return Err(Anomaly::interrupted("rtdb.ordered-index/cancelled", "Ordered index build cancelled"));
        }
        let mut payload = Vec::new();
        payload.extend_from_slice(b"RTDBORD16");
        payload.extend_from_slice(&(owner.pages.len() as u32).to_be_bytes());
        let object = stager.stage_bytes(&payload)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: Vec::new() })
    }
}

pub fn ordered_index_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(OrderedSpecCodec),
        claims: Arc::new(OrderedClaimProvider),
        reader: Arc::new(OrderedReader),
        builder: Arc::new(OrderedDerivedBuilder),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_spec_codec_validates_distinct_stored_columns() {
        let codec = OrderedSpecCodec;
        let table = TableRef::new("public", "events");
        let spec = codec.validate(&table, "events_ts", &["ts".into(), "_id".into()], &[], &BTreeMap::new()).unwrap();
        assert!(codec.render(&spec).unwrap().is_empty());
        assert!(codec.validate(&table, "dup", &["ts".into(), "ts".into()], &[], &BTreeMap::new()).is_err());
        assert!(codec.validate(&table, "sys", &["_valid_from".into()], &[], &BTreeMap::new()).is_err());
    }
}
