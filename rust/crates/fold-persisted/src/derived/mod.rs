use rtdb_format::derived::{FormatGeneration, KindId};

pub mod entity_history;
mod job;
mod kinds;
mod port;
mod staged;

pub use job::{ArtefactDefinition, ArtefactJob, ArtefactSource};
pub use kinds::DerivedKinds;
pub use port::{BuiltDerived, DerivedBuilder, DerivedStager, OwnerEvents, StagedObject};
pub use staged::StagedDerived;
mod publication;

pub use publication::{DerivedCatalog, DerivedInput, DerivedPublisher};

mod build;

pub use build::{ArtefactBuilder, ArtefactKind, ArtefactPublisher, ArtefactView, SnapshotSource, refusals};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerPolicy {
    Trie,
    Group,
    Pack,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindDescriptor {
    pub id: KindId,
    pub format: FormatGeneration,
    pub owner: OwnerPolicy,
}
