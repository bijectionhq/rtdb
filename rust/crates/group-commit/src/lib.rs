//! Ordered WAL batching with caller-supplied time and I/O completions.
#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented
    )
)]

pub mod pipeline;
pub mod runner;

pub use pipeline::{
    BatchFailure, CommitTicket, FailureStage, FlushBatch, GroupCommitConfig, GroupCommitPipeline,
    PipelineMetrics, SyncBatchId,
};
pub use runner::{
    CommitError, CommitSender, CommitWaiter, DurableWalSink, GroupCommitRunner, MockWalSink,
};
