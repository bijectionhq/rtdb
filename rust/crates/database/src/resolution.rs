//! The port that resolves the statements of a session's write to effects over one captured read.

use std::sync::Arc;

use rtdb_domain::claim::evidence::ClaimEvidence;
use rtdb_domain::claim::reads::ClaimReads;
use rtdb_fold_persisted::read::Read;
use rtdb_tx::transact::{CatalogEffect, RowEffect};
use rtdb_tx_contract::{
    returned_rows::ReturnedRows,
    transaction_api::submission::SubmitOptions,
    values::{SqlArguments, SqlBinding, TxOp},
};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::DecisionScope};

pub trait Resolver: Send + Sync {
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions, visibility: DecisionScope) -> Result<Box<dyn ResolutionBatch>>;
}

#[async_trait::async_trait]
pub trait ResolutionBatch: Send + Sync {
    async fn apply(&mut self, operation: TxOp) -> Result<()>;
    async fn apply_returning(&mut self, sql: &str, binding: &SqlBinding, arguments: Option<&SqlArguments>) -> Result<ReturnedRows>;
    /// The base fold and masks with the transaction key and private segments installed.
    fn read(&self) -> Result<Read>;
    fn claim_reads(&self) -> &Arc<ClaimReads>;
    /// Finishes a batch with the resolved effects and the evidence its statements observed.
    async fn finish(self: Box<Self>) -> Result<ResolvedWrite>;
}

/// The typed catalog and row effects resolved at one capture and the evidence the session seals for ordering.
pub struct ResolvedWrite {
    catalog_effects: Vec<CatalogEffect>,
    row_effects: Vec<RowEffect>,
    claim: ClaimEvidence,
}

impl ResolvedWrite {
    pub fn new(
        catalog_effects: Vec<CatalogEffect>,
        row_effects: Vec<RowEffect>,
        claim: ClaimEvidence,
    ) -> Self {
        Self { catalog_effects, row_effects, claim }
    }

    pub fn catalog_effects(&self) -> &[CatalogEffect] { &self.catalog_effects }
    pub fn row_effects(&self) -> &[RowEffect] { &self.row_effects }
    pub fn claim(&self) -> &ClaimEvidence { &self.claim }

    pub fn into_parts(self) -> (Vec<CatalogEffect>, Vec<RowEffect>, ClaimEvidence) {
        (self.catalog_effects, self.row_effects, self.claim)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolved_write_keeps_catalog_and_row_effects_typed_apart() {
        use rtdb_domain::claim::evidence::ClaimBinding;
        use rtdb_domain::claim::footprint::ClaimFootprint;
        use rtdb_storage_encoding::coord::Cut;
        use rtdb_value::id::{EntityId, TableRef};

        let table = TableRef::new("public", "docs");
        let catalog = vec![CatalogEffect::Declare {
            table: table.clone(),
            change: rtdb_tx::transact::Declaration::Erasable,
        }];
        let rows = vec![RowEffect::Erase {
            table,
            ids: vec![EntityId::Integer(1)],
            permit_digest: None,
        }];
        let claim = ClaimEvidence {
            basis: Cut::new([1; 16], 1),
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Unbound,
            live_at: None,
            valid_at: None,
        };
        let resolved = ResolvedWrite::new(catalog, rows, claim);
        assert_eq!(resolved.catalog_effects().len(), 1);
        assert_eq!(resolved.row_effects().len(), 1);
        let (catalog_out, row_out, _) = resolved.into_parts();
        assert!(matches!(catalog_out.as_slice(), [CatalogEffect::Declare { .. }]));
        assert!(matches!(row_out.as_slice(), [RowEffect::Erase { .. }]));
    }
}
