mod job;
mod staged;

pub use job::{ArtefactDefinition, ArtefactJob, ArtefactSource};
pub use staged::{StagedDerived, staged_file_sha256};
