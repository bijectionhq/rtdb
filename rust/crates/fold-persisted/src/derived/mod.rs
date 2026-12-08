
use rtdb_format::derived::{FormatGeneration, KindId};

pub mod entity_history;
mod kinds;
mod port;
mod repairs;
mod staged;

pub use kinds::DerivedKinds;
pub use repairs::{Damage, DamageCause, DerivedRepairs, RepairRequest};
pub use port::{BuiltDerived, CancelCheck, CancelFlag, DerivedBuilder, DerivedStager, OwnerEvents, StagedObject};
pub use staged::StagedDerived;
mod publication;

pub use publication::{DerivedCatalog, DerivedInput, DerivedPublisher};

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
