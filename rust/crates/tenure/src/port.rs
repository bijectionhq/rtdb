use std::{future::Future, pin::Pin};

pub use rtdb_types::kernel::{Epoch, Pos, TenureKind, Time};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guard {
    None,
    Quiet { ms: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Promise {
    pub current: Epoch,
    pub tenure: TenureKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimRefusal {
    Fenced(Promise),
    Active,
    Ended,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub head: Pos,
    pub epoch: Epoch,
    pub tenure: Option<TenureKind>,
    pub mine: bool,
    pub ended: bool,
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

    fn claim(&self, epoch: Epoch) -> PortFuture<'_, Result<Pos, ClaimRefusal>>;
    /// Success attests the exact group's identity in the committed prefix.
    /// A possibly committed prefix is reported as unavailable.
    fn append<'a>(
        &'a self,
        epoch: Epoch,
        at: Pos,
        batch: &'a Self::Batch,
    ) -> PortFuture<'a, Result<Pos, AppendError>>;
    fn head_lin(&self, epoch: Epoch) -> PortFuture<'_, Result<Head, HeadError>>;
}

pub trait TerminalLog: FencedLog {
    fn claim_guarded(
        &self,
        epoch: Epoch,
        guard: Guard,
    ) -> PortFuture<'_, Result<Pos, ClaimRefusal>>;
    /// The terminal link is conditional on the committed head being `at`.
    fn end(&self, epoch: Epoch, at: Pos) -> PortFuture<'_, Result<(), AppendError>>;
}

pub fn ended(view: &Head) -> bool {
    view.ended
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan<A> {
    Stay,
    Claim { guard: Guard, expect: Option<Pos> },
    Release { to: Option<A>, retire: bool },
}
