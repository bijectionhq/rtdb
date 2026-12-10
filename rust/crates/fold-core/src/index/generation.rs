//! Index generations (round-27 E4, wave 46 I5) and the purge surfaces of an index (wave 46 I8).
//!
//! A deploy that adds or changes a projection stages a generation at a logged position, so every replica, failover and
//! fork agrees on it. From that position the writer maintains the staged generation's head section in each commit, and a
//! backfill derives a section for every retained segment, history included. The define that names the projection
//! commits with its release only when that coverage is complete, and activates the generation at its own position.
//! A committed schema therefore never names an uncovered index, no read mixes generations, and nothing is `Building`.

use std::collections::BTreeSet;

use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Iid, TableRef}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::projection::Kind;

const ROUTER_SCHEMA: &str = "xt";
const ROUTER_GENERATIONS: &str = "index_router_generations";
const ROUTER_MODELS: &str = "index_router_models";

pub fn router_generations_table() -> TableRef { TableRef::new(ROUTER_SCHEMA, ROUTER_GENERATIONS) }
pub fn router_models_table() -> TableRef { TableRef::new(ROUTER_SCHEMA, ROUTER_MODELS) }

/// Router rows carry internal lifecycle and training information outside the SQL relation catalog.
pub fn is_router_table(table: &TableRef) -> bool {
    table.schema == ROUTER_SCHEMA && matches!(table.table.as_str(), ROUTER_GENERATIONS | ROUTER_MODELS)
}

/// A learned section names the model row that routes every version in it.
/// The erase pass derives the same identity from the model's ledger subject without reading learned contents.
pub fn router_section_identity(model: Iid) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb.index.router-section.v1\0").chain_update(model.as_bytes()).finalize().into()
}

/// Router sections masked by the lineage erase ledger, including entries of surviving versions.
pub fn masked_router_sections(erasures: &crate::erasure::LineageErasures) -> BTreeSet<[u8; 32]> {
    erasures.table(&router_models_table()).into_iter().flat_map(|models| {
        models.exact().map(|(iid, _, _)| iid).chain(models.marks().map(|(iid, _)| iid))
    }).map(router_section_identity).collect()
}

/// One generation of an index: the projection identity it derives ([`super::projection::Projection::identity`]) and
/// the log position that staged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation {
    pub identity: [u8; 32],
    pub staged_at: u64,
}

/// How far a staged generation's backfill has come: the retained segments it must cover and those it has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Coverage {
    pub segments: u64,
    pub built: u64,
}

impl Coverage {
    pub fn complete(self) -> bool { self.built >= self.segments }
}

/// The generations of one index: those activated, each from its activation position, and at most one staged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Generations {
    activated: Vec<(u64, Generation)>,
    staged: Option<(Generation, Coverage)>,
}

impl Generations {
    /// Stages `generation`, replacing an earlier staged one, whose sections are dropped with it.
    pub fn stage(&mut self, generation: Generation, coverage: Coverage) {
        self.staged = Some((generation, coverage));
    }

    /// Records the staged generation's backfill progress.
    pub fn covered(&mut self, coverage: Coverage) -> Result<()> {
        let Some((_, staged)) = self.staged.as_mut() else {
            return Err(Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "No index generation is staged"));
        };
        *staged = coverage;
        Ok(())
    }

    /// Activates the staged generation at `at`, the position of the define that commits it with its release; refused
    /// while its coverage is incomplete, so the define waits rather than naming an uncovered index.
    pub fn activate(&mut self, at: u64) -> Result<Generation> {
        let Some((generation, coverage)) = self.staged else {
            return Err(Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "No index generation is staged"));
        };
        if !coverage.complete() || at < generation.staged_at {
            return Err(Anomaly::from_code(crate::errors::STAGED_INDEX_UNCOVERED, "A staged index generation does not yet cover every retained segment"));
        }
        self.staged = None;
        self.activated.push((at, generation));
        Ok(generation)
    }

    /// The one generation a read at `cut` uses: the last activated at or before it.
    pub fn active_at(&self, cut: u64) -> Option<Generation> {
        self.activated.iter().rev().find(|(at, _)| *at <= cut).map(|(_, generation)| *generation)
    }

    /// The generation staged and not yet active, which reads never use.
    pub fn staged(&self) -> Option<(Generation, Coverage)> { self.staged }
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

/// One phase of a committed place router's lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterGenerationState {
    Staged,
    Active { activated_at: Version },
    Tainted { tainted_at: Version },
    Retired { retired_at: Version },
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
    pub fn activate(self, at: Version, coverage: Coverage) -> Result<Self> {
        if self.state != RouterGenerationState::Staged || at <= self.id.staged_at {
            return Err(Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "The router has no stage eligible for activation"));
        }
        if !coverage.complete() {
            return Err(Anomaly::from_code(crate::errors::STAGED_INDEX_UNCOVERED, "The router does not cover every retained segment at its place"));
        }
        Ok(Self { state: RouterGenerationState::Active { activated_at: at }, ..self })
    }

    /// Fence a generation as soon as one of its training units is closed.
    pub fn taint(self, at: Version) -> Result<Self> {
        let last = match self.state {
            RouterGenerationState::Staged => self.id.staged_at,
            RouterGenerationState::Active { activated_at } => activated_at,
            RouterGenerationState::Tainted { tainted_at } if at >= tainted_at => return Ok(self),
            RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. } => return Err(invalid_router_transition()),
        };
        if at <= last { return Err(invalid_router_transition()); }
        Ok(Self { state: RouterGenerationState::Tainted { tainted_at: at }, ..self })
    }

    /// Record the retirement of a tainted generation after the owner has removed all learned state and routed sections.
    pub fn retire(self, at: Version) -> Result<Self> {
        match self.state {
            RouterGenerationState::Tainted { tainted_at } if at > tainted_at => {
                Ok(Self { state: RouterGenerationState::Retired { retired_at: at }, ..self })
            }
            _ => Err(invalid_router_transition()),
        }
    }

    /// Decode a committed state row without accepting an out-of-order lifecycle stamp.
    pub fn from_record(id: RouterGenerationId, state: RouterGenerationState) -> Result<Self> {
        let transitioned_at = match state {
            RouterGenerationState::Staged => return Ok(Self { id, state }),
            RouterGenerationState::Active { activated_at } => activated_at,
            RouterGenerationState::Tainted { tainted_at } => tainted_at,
            RouterGenerationState::Retired { retired_at } => retired_at,
        };
        if transitioned_at <= id.staged_at { return Err(invalid_router_transition()); }
        Ok(Self { id, state })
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
        match kind {
            Kind::Vector { .. } => &[Self::Sections, Self::Head, Self::Router],
            Kind::Ordered(_) | Kind::Text { .. } | Kind::Spatial { .. } => &[Self::Sections, Self::Head],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generation(byte: u8, staged_at: u64) -> Generation { Generation { identity: [byte; 32], staged_at } }

    #[test]
    fn a_staged_generation_activates_only_once_covered_and_reads_never_mix_generations() {
        let mut generations = Generations::default();
        generations.stage(generation(1, 10), Coverage { segments: 2, built: 0 });
        assert!(generations.activate(11).is_err());
        generations.covered(Coverage { segments: 2, built: 2 }).unwrap();
        assert_eq!(generations.activate(12).unwrap(), generation(1, 10));
        generations.stage(generation(2, 20), Coverage { segments: 0, built: 0 });
        generations.activate(25).unwrap();
        assert_eq!(generations.active_at(11), None);
        assert_eq!(generations.active_at(12), Some(generation(1, 10)));
        assert_eq!(generations.active_at(24), Some(generation(1, 10)));
        assert_eq!(generations.active_at(25), Some(generation(2, 20)));
        assert!(generations.activate(30).is_err(), "nothing is staged");
    }

    #[test]
    fn only_a_vector_index_keeps_a_router_surface() {
        assert!(IndexSurface::of(&Kind::Vector { column: "v".to_owned(), dimensions: 2, model: None }).contains(&IndexSurface::Router));
        assert!(!IndexSurface::of(&Kind::Spatial { column: "at".to_owned() }).contains(&IndexSurface::Router));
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
        let covered = Coverage { segments: 2, built: 2 };
        assert!(staged.clone().activate(Version(11), Coverage { segments: 2, built: 1 }).is_err());
        assert!(staged.clone().activate(Version(10), covered).is_err());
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
