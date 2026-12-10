//! Kind-agnostic persisted source values, family schemas, and the passive [`SourceRegister`]
//! (Pass F §1.3, §2, §3.1, cross-pass X7 / X7-o / X7-c / X7-w / X7-k / X7-r / X7-r',
//! X12–X12'''''', and binding Amendment 9).

pub mod binding;
pub mod credential;
pub mod decode_env;
mod demand;
pub mod fault_state;
pub mod kind;
pub mod position;
pub mod register;
pub mod errors;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.source.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}

pub use binding::{
    BindingState, MapperSpec, OwnedBinding, OwnedBindingState, PendingRelease, SourceBinding,
    UpstreamLease,
};
pub use credential::CredentialRef;
pub use decode_env::{Charset, DecodeEnvironment, ReaderSchema, RefusalPolicy};
pub use demand::SourceDemand;
pub use fault_state::{
    ApplyStatus, Evidence, EvidenceDetail, FaultSite, HaltedReason, KafkaSite, PgSite, RefusalCode,
    RefusalSummary, RtdbCheck,
};
pub use kind::SourceKindId;
pub use position::{
    Cursor, CursorComparison, Frontier, FrontierFixed, Lane, LaneCursor, LaneFrontier, Mark,
    Position, SourcePhase, Tier, UpstreamId,
};
pub use register::{
    EraseRef, Reinstated, SOURCE_SECTION_FAMILY, SOURCE_SNAPSHOT_FAMILY, SourceFoldContext,
    SourceRegister, SourceSection,
};
