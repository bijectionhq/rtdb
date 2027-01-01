//! Router generations of a vector index (round-27 E2, wave 46 I3) and the purge surfaces of an index (wave 46 I8).
//!
//! An index projection itself has no generation object: a deploy stages it on the committed definition at a logged
//! position, the writer and backfill derive its sections, and the define that names it activates it only when
//! [`super::lifecycle::SectionCoverage::complete`] admits the coverage at its decision cut.

use rtdb_storage_encoding::{coord::Version, id::Iid};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{lifecycle::SectionCoverage, projection::Kind, router_rules::{self, NotActivated}};
pub use super::router_rules::RouterGenerationState;

#[path = "generation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod generation_step;
use generation_step::Surfaces;

const ROUTER_SCHEMA: &str = "xt";
const ROUTER_GENERATIONS: &str = "index_router_generations";
const ROUTER_MODELS: &str = "index_router_models";

pub fn router_generations_table() -> TableRef { TableRef::new(ROUTER_SCHEMA, ROUTER_GENERATIONS) }
pub fn router_models_table() -> TableRef { TableRef::new(ROUTER_SCHEMA, ROUTER_MODELS) }

pub fn router_generations_table_ref() -> &'static TableRef {
    static TABLE: std::sync::OnceLock<TableRef> = std::sync::OnceLock::new();
    TABLE.get_or_init(router_generations_table)
}

pub fn router_models_table_ref() -> &'static TableRef {
    static TABLE: std::sync::OnceLock<TableRef> = std::sync::OnceLock::new();
    TABLE.get_or_init(router_models_table)
}

/// Router rows carry internal lifecycle and training information outside the SQL relation catalog.
pub fn is_router_table(table: &TableRef) -> bool {
    generation_step::holds_routers(
        table.schema == ROUTER_SCHEMA, table.table == ROUTER_GENERATIONS, table.table == ROUTER_MODELS)
}

/// A learned section names the model row that routes every version in it.
/// The erase pass derives the same identity from the model's ledger subject without reading learned contents.
pub fn router_section_identity(model: Iid) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb.index.router-section.v1\0").chain_update(model.as_bytes()).finalize().into()
}

/// A vector index at one logical place, within one incarnation of its table.
/// Place bytes are the typed index key's place, preserved when that place moves between owners.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RouterScope {
    pub table: TableRef,
    pub projection: [u8; 32],
    pub table_generation: u64,
    pub place: Vec<u8>,
}

/// The immutable identity of a committed router stage on the database's version line.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RouterGenerationId {
    pub scope: RouterScope,
    pub staged_at: Version,
}

/// A place router's committed lifecycle record.
/// A tainted router cannot serve, and a retirement marker carries no learned state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouterGeneration {
    id: RouterGenerationId,
    state: RouterGenerationState,
}

/// A place owner's durable retirement of a model row named by an erase ledger.
/// The witness names the storage id and commit version without carrying learned values or units.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RouterRetirement {
    pub database: [u8; 16],
    pub model: Iid,
    pub retired_at: Version,
}

impl RouterGeneration {
    pub fn staged(scope: RouterScope, at: Version) -> Self {
        Self { id: RouterGenerationId { scope, staged_at: at }, state: RouterGenerationState::Staged }
    }

    pub fn id(&self) -> &RouterGenerationId { &self.id }

    pub fn state(&self) -> RouterGenerationState { self.state }

    /// Activate this staged router once its owner has proved coverage at the decision cut.
    pub fn activate(self, at: Version, coverage: SectionCoverage) -> Result<Self> {
        let state = router_rules::activated(self.state, self.id.staged_at, at, coverage.complete()).map_err(|refused| match refused {
            NotActivated::NoStage => Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "The router has no stage eligible for activation"),
            NotActivated::Uncovered => Anomaly::from_code(
                rtdb_domain::errors::STAGED_INDEX_UNCOVERED, "The router does not cover every retained segment at its place"),
        })?;
        Ok(Self { state, ..self })
    }

    /// Fence a generation as soon as one of its training units is closed.
    pub fn taint(self, at: Version) -> Result<Self> {
        let state = router_rules::tainted(self.state, self.id.staged_at, at).ok_or_else(invalid_router_transition)?;
        Ok(Self { state, ..self })
    }

    /// Record the retirement of a tainted generation after the owner has removed all learned state and routed sections.
    pub fn retire(self, at: Version) -> Result<Self> {
        let state = router_rules::retired(self.state, at).ok_or_else(invalid_router_transition)?;
        Ok(Self { state, ..self })
    }

    /// Decode a committed state row without accepting an out-of-order lifecycle stamp.
    pub fn from_record(id: RouterGenerationId, state: RouterGenerationState) -> Result<Self> {
        let in_order = router_rules::in_order(state, id.staged_at);
        generation_step::committed_row(in_order, Self { id, state }).ok_or_else(invalid_router_transition)
    }
}

fn invalid_router_transition() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PROJECTION, "The router generation cannot take this transition")
}

/// One physical surface an index keeps, each listed in a `PurgeReceipt` once an erase has rewritten or released it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexSurface {
    /// Segment sections, summaries included, rewritten with the segments holding an erased version or its retraction.
    Sections,
    /// In-memory head sections, which hide erased versions from the erase cut and drop them at the next flush.
    Head,
    /// Vector router generations trained on a sample holding an erased unit, retrained and retired.
    Router,
}

impl IndexSurface {
    /// The surfaces an index of `kind` keeps.
    pub fn of(kind: &Kind) -> &'static [IndexSurface] {
        let vector = match kind {
            Kind::Vector { .. } => true,
            Kind::Ordered(_) | Kind::Text { .. } | Kind::SqlText { .. } | Kind::Spatial { .. } => false,
        };
        match generation_step::surfaces(vector) {
            Surfaces::Routed => &[Self::Sections, Self::Head, Self::Router],
            Surfaces::Plain => &[Self::Sections, Self::Head],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{SpatialEncoding, VectorEncoding};

    #[test]
    fn only_a_vector_index_keeps_a_router_surface() {
        assert!(IndexSurface::of(&Kind::Vector { column: "v".to_owned(), dimensions: 2, encoding: VectorEncoding::Typed { model: None }, router: crate::projection::RouterScheme::LearnedPerPartition }).contains(&IndexSurface::Router));
        assert!(!IndexSurface::of(&Kind::Spatial { column: "at".to_owned(), encoding: SpatialEncoding::TypedPoint }).contains(&IndexSurface::Router));
    }

    #[test]
    fn router_lookups_borrow_the_tables_that_effects_name() {
        assert_eq!(router_models_table_ref(), &router_models_table());
        assert_eq!(router_generations_table_ref(), &router_generations_table());
    }

    #[test]
    fn router_identity_distinguishes_place_projection_table_incarnation_and_stage() {
        let scope = RouterScope {
            table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 3, place: b"alpha".to_vec(),
        };
        let original = RouterGeneration::staged(scope.clone(), Version(10));
        for other in [
            RouterScope { table: TableRef::new("app", "other"), ..scope.clone() },
            RouterScope { projection: [2; 32], ..scope.clone() },
            RouterScope { table_generation: 4, ..scope.clone() },
            RouterScope { place: b"beta".to_vec(), ..scope.clone() },
        ] {
            assert_ne!(original.id(), RouterGeneration::staged(other, Version(10)).id());
        }
        assert_ne!(original.id(), RouterGeneration::staged(scope, Version(11)).id());
        assert_eq!(original.state(), RouterGenerationState::Staged);
    }

    #[test]
    fn router_activation_requires_coverage_and_retirement_is_terminal() {
        let scope = RouterScope {
            table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 3, place: b"alpha".to_vec(),
        };
        let staged = RouterGeneration::staged(scope, Version(10));
        let covered = SectionCoverage { held: 2, missing: 0, owners: 1 };
        assert!(staged.clone().activate(Version(11), SectionCoverage { held: 1, missing: 1, owners: 1 }).is_err());
        assert!(staged.clone().activate(Version(10), covered).is_err());
        assert_eq!(staged.clone().activate(Version(11), SectionCoverage { held: 0, missing: 0, owners: 0 })
            .unwrap_err().code, rtdb_domain::errors::STAGED_INDEX_UNCOVERED);
        let active = staged.clone().activate(Version(11), covered).unwrap();
        assert_eq!(active.state(), RouterGenerationState::Active { activated_at: Version(11) });
        assert!(active.clone().retire(Version(20)).is_err());
        for generation in [staged, active] {
            let tainted = generation.taint(Version(20)).unwrap();
            assert!(tainted.clone().activate(Version(21), covered).is_err());
            assert_eq!(tainted.clone().taint(Version(21)).unwrap(), tainted);
            let retired = tainted.retire(Version(21)).unwrap();
            assert_eq!(retired.state(), RouterGenerationState::Retired { retired_at: Version(21) });
            assert!(retired.clone().activate(Version(22), covered).is_err());
            assert!(retired.taint(Version(22)).is_err());
        }
    }
}
