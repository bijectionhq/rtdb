//! The tenure port over one log: the writer session's claim, append,
//! `head_lin`, release and end.

use bytes::Bytes;
use rtdb_tenure::port::{
    AppendError, ClaimRefusal, Epoch as TenureEpoch, FencedLog, HeadError, HeadView, PortFuture,
    Pos, Promise, TenureKind, TerminalLog,
};

use crate::{Epoch, JournalError, LogHandle, Lsn, NodeId, Record, Tenure};

impl FencedLog for LogHandle {
    type Batch = Vec<Bytes>;
    type Node = NodeId;

    fn claim(&self, epoch: TenureEpoch) -> PortFuture<'_, Result<Pos, ClaimRefusal>> {
        Box::pin(async move {
            self.claim_serving(Epoch(epoch.0))
                .await
                .map(|(adopted, _)| Pos(adopted.0))
                .map_err(claim_refusal)
        })
    }

    fn append<'a>(
        &'a self,
        epoch: TenureEpoch,
        at: Pos,
        batch: &'a Self::Batch,
    ) -> PortFuture<'a, Result<Pos, AppendError>> {
        // The port's bytes carry no record kind, so each counts as masking: an over-report only costs readers the
        // mirrored head.
        let records: Vec<Record> = batch.iter().map(|bytes| Record { bytes: bytes.clone(), masking: true }).collect();
        Box::pin(async move {
            LogHandle::append(self, Epoch(epoch.0), Lsn(at.0), records)
                .await
                .map(|pos| Pos(pos.0))
                .map_err(append_error)
        })
    }

    fn head_lin(&self, epoch: TenureEpoch) -> PortFuture<'_, Result<HeadView<NodeId>, HeadError>> {
        Box::pin(async move {
            LogHandle::head_lin(self)
                .await
                .map(|head| head.view(Epoch(epoch.0)))
                .map_err(|_| HeadError::Unavailable)
        })
    }

    fn release(
        &self,
        epoch: TenureEpoch,
        to: Option<NodeId>,
    ) -> PortFuture<'_, Result<(), AppendError>> {
        Box::pin(async move {
            LogHandle::release(self, Epoch(epoch.0), to)
                .await
                .map_err(append_error)
        })
    }
}

impl TerminalLog for LogHandle {
    fn end(
        &self,
        epoch: TenureEpoch,
        size: Pos,
        dispose: bool,
    ) -> PortFuture<'_, Result<(), AppendError>> {
        Box::pin(async move {
            LogHandle::end(self, Epoch(epoch.0), Lsn(size.0), dispose)
                .await
                .map_err(append_error)
        })
    }
}

pub(crate) fn tenure_kind(tenure: Tenure) -> TenureKind {
    match tenure {
        Tenure::Writer => TenureKind::Writer,
        Tenure::Custody => TenureKind::Custody,
    }
}

fn promise(current: Epoch, tenure: Tenure) -> Promise {
    Promise {
        current: TenureEpoch(current.0),
        tenure: tenure_kind(tenure),
    }
}

fn claim_refusal(error: JournalError) -> ClaimRefusal {
    match error {
        JournalError::Fenced { current, tenure } => ClaimRefusal::Fenced(promise(current, tenure)),
        JournalError::Active { .. } => ClaimRefusal::Active,
        JournalError::Ended { .. } => ClaimRefusal::Ended,
        JournalError::Unauthorized => ClaimRefusal::Unauthorized,
        _ => ClaimRefusal::Unavailable,
    }
}

fn append_error(error: JournalError) -> AppendError {
    match error {
        JournalError::Fenced { current, tenure } => AppendError::Fenced(promise(current, tenure)),
        JournalError::Conflict { .. } => AppendError::Conflict,
        JournalError::Full => AppendError::Full,
        JournalError::Ended { .. } => AppendError::Ended,
        _ => AppendError::Unavailable,
    }
}
