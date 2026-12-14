
use rtdb_format::derived::{FormatGeneration, KindId};

pub mod entity_history;
mod port;
mod staged;

pub use port::{BuiltDerived, CancelCheck, CancelFlag, DerivedBuilder, DerivedStager, OwnerEvents, StagedObject};
pub use staged::StagedDerived;
mod publication;

pub use publication::DerivedPublisher;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindDescriptor {
    pub id: KindId,
    pub format: FormatGeneration,
}
