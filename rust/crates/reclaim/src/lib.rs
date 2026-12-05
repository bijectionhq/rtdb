//! Reachability and reclamation decisions for database resources.

#![forbid(unsafe_code)]

mod classify;
pub mod collection;
mod decision;
mod disposal;
mod edges;
pub mod erase;
mod grant;
mod graph;
mod image;
pub mod ledger;
mod name;
mod policy;
mod process;
mod state;
mod step;

pub use classify::{ReadOutcome, classify, classify_session};
pub use disposal::{DisposalImage, TerminalState, TerminalStateImage, dispose};
pub use edges::{CutLife, EdgeSet, Edges, RecoveryEdges, Scope, SourceWatermarks};
pub use grant::{
    Grant, SourceTrimGrant, TrimGrant, grant, grant_trim, grant_trim_src, plan, settle,
    trim_bound, trim_bound_src,
};
pub use graph::{Explanation, Origin, PathStep, Reach, reach, why};
pub use image::{RestoreError, StateImage};
pub use name::{
    Cuts, Digest, Epoch, DatabaseId, Name, Owner, Position, Reason, Refusal, RootId,
    SourcePosition, Src, Target,
};
pub use policy::{FeedHoldHistory, check_history_floor, expire_feed_holds};
pub use process::{Age, Dropped, IoPermit, LocalId, Proposal, RootError, RootTable};
pub use state::{AllocationRecord, AllocationStatus, Installed, Root, State, install};
pub use step::{
    advance_head, clip, create, end, release, release_allocation, retain, retain_recovery,
    retain_session,
};
