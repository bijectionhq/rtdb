use rtdb_format::derived::{IndexDeclaration, KindId};
use serde::{Deserialize, Serialize};

use crate::{Expr, SortExpr, TableBinding};

/// The shape of a side-index access claim placed on a `Scan`.
///
/// Claims carry no limit: `ORDER BY ... LIMIT` is always the ordinary `SortLimit` above the scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ClaimShape {
    /// Narrows the scan to a superset of candidate IIDs; the host resolves visibility and re-checks every predicate.
    Narrow,
    /// Produces a bound-ordered stream of `(iid, OrderBound)` over the exact `order_key` expression.
    Ordered {
        order_key: Expr,
        descending: bool,
        nulls_first: bool,
    },
}

/// One costed claim proposed by a plug-in's [`ClaimProvider`] and attached to a `Scan`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AccessClaim {
    pub kind: KindId,
    pub declaration_name: String,
    pub declaration_generation: u64,
    pub shape: ClaimShape,
    pub cost: u64,
    /// Opaque plug-in claim payload (for example, query term or `ClaimStatistics` over `Fixed<T>`).
    pub payload: Vec<u8>,
}

/// The bound plan context visible to a [`ClaimProvider`] during claim selection.
pub struct ClaimContext<'a> {
    pub table: &'a TableBinding,
    pub predicates: &'a [Expr],
    pub order_by: Option<&'a [SortExpr]>,
    pub declarations: &'a [IndexDeclaration],
}

/// Passive claim provider port implemented by each side-index plug-in.
pub trait ClaimProvider: Send + Sync {
    fn kind(&self) -> KindId;
    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim>;
}

/// Selects at most one lowest-cost claim across all registered providers, breaking ties deterministically.
pub fn select_claim(providers: &[&dyn ClaimProvider], context: &ClaimContext<'_>) -> Option<AccessClaim> {
    providers.iter()
        .flat_map(|provider| provider.propose(context))
        .min_by(|left, right| {
            left.cost.cmp(&right.cost)
                .then_with(|| left.kind.cmp(&right.kind))
                .then_with(|| left.declaration_name.cmp(&right.declaration_name))
                .then_with(|| left.declaration_generation.cmp(&right.declaration_generation))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::TableRef, ordered::StructFields};
    use crate::QualifiedTable;

    struct StaticProvider {
        kind: KindId,
        claim: Option<AccessClaim>,
    }

    impl ClaimProvider for StaticProvider {
        fn kind(&self) -> KindId { self.kind.clone() }
        fn propose(&self, _: &ClaimContext<'_>) -> Vec<AccessClaim> {
            self.claim.clone().into_iter().collect()
        }
    }

    #[test]
    fn select_claim_chooses_the_lowest_cost_deterministically() {
        let table = TableBinding::new(
            QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
            None,
            StructFields::new(),
        );
        let cheap = AccessClaim {
            kind: KindId::literal("search"),
            declaration_name: "docs_body".into(),
            declaration_generation: 3,
            shape: ClaimShape::Narrow,
            cost: 10,
            payload: vec![1],
        };
        let pricey = AccessClaim {
            kind: KindId::literal("ordered"),
            declaration_name: "docs_a".into(),
            declaration_generation: 1,
            shape: ClaimShape::Narrow,
            cost: 50,
            payload: vec![2],
        };
        let a = StaticProvider { kind: KindId::literal("ordered"), claim: Some(pricey) };
        let b = StaticProvider { kind: KindId::literal("search"), claim: Some(cheap.clone()) };
        let context = ClaimContext { table: &table, predicates: &[], order_by: None, declarations: &[] };
        assert_eq!(select_claim(&[&a, &b], &context), Some(cheap));
    }
}
