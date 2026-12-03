//! The log port a writer tenure runs over (SPEC §2 P1, CONTRACT.md §10).
//!
//! One claim kind: the keepers admit a claim after the current tenure
//! released (to this caller or to nobody) or after the genesis `q_W` of quiet,
//! and refuse `Active` otherwise. A release is the tenure's own end: once it
//! is sent the caller never serves again under that epoch.

use std::{future::Future, pin::Pin};

pub use rtdb_types::kernel::{Epoch, Pos, TenureKind, Time};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Promise {
    pub current: Epoch,
    pub tenure: TenureKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimRefusal {
    /// A promise at or above the requested epoch.
    Fenced(Promise),
    /// The current tenure has neither released nor been quiet for `q_W`.
    Active,
    /// The log ended; it has no further tenures.
    Ended,
    /// Definite: this node is outside the log's `writer_scope` (a pool or cell move).
    Unauthorized,
    /// The claim may have taken effect.
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendError {
    Fenced(Promise),
    Conflict,
    Full,
    Ended,
    Unavailable,
}

/// The fenced part of a linearizable head, relative to the caller's epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub head: Pos,
    pub epoch: Epoch,
    pub tenure: Option<TenureKind>,
    /// The caller's own session holds the current Writer tenure at the asked epoch.
    pub mine: bool,
    pub ended: bool,
}

/// `head_lin`: the fenced head plus the keepers' hints about the holder.
/// `holder_node`, `released` and `released_to` decide nothing; they let an
/// activator redirect instead of claiming (SPEC §5.1 A6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadView<N> {
    pub head: Head,
    /// The node named by the certificate that sealed the current tenure.
    pub holder_node: Option<N>,
    /// The current tenure committed a release.
    pub released: bool,
    /// The addressee of that release, if any.
    pub released_to: Option<N>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadError {
    Unavailable,
}

pub type PortFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Positions refer to the effective journal history.
/// A Kafka adapter reads through its raw barrier before projecting the observed prefix.
pub trait FencedLog: Send + Sync {
    type Batch;
    /// A node id, as written in node certificates.
    type Node;

    /// The one claim: a Writer tenure at `epoch`. Returns the adopted head.
    fn claim(&self, epoch: Epoch) -> PortFuture<'_, Result<Pos, ClaimRefusal>>;
    /// Success attests the exact group's identity in the committed prefix.
    /// A possibly committed prefix is reported as unavailable.
    fn append<'a>(
        &'a self,
        epoch: Epoch,
        at: Pos,
        batch: &'a Self::Batch,
    ) -> PortFuture<'a, Result<Pos, AppendError>>;
    fn head_lin(&self, epoch: Epoch) -> PortFuture<'_, Result<HeadView<Self::Node>, HeadError>>;
    /// The tenure's own end, addressed to `to` or to nobody. Irrevocable: the
    /// caller closes its view and stops appending before it sends this, and
    /// never serves again under `epoch`, whatever the outcome.
    fn release(
        &self,
        epoch: Epoch,
        to: Option<Self::Node>,
    ) -> PortFuture<'_, Result<(), AppendError>>;
}

pub trait TerminalLog: FencedLog {
    /// The terminal link, conditional on the committed head being `at`.
    /// `dispose` is the final deletion grant for the incarnation.
    fn end(&self, epoch: Epoch, at: Pos, dispose: bool) -> PortFuture<'_, Result<(), AppendError>>;
}

pub fn ended(view: &Head) -> bool {
    view.ended
}

/// What a session is asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan<A> {
    /// Claim the next epoch.
    Claim,
    /// Drain, then release to `to`; or, when `retire`, end the log at the drained head.
    Release { to: Option<A>, retire: bool },
}
