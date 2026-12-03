use std::sync::Arc;

use bytes::Bytes;
use rtdb_tenure::port::{
    AppendError, ClaimRefusal, Epoch as RtdbEpoch, FencedLog, Guard as RtdbGuard, Head, HeadError,
    PortFuture, Pos, Promise, TenureKind, TerminalLog,
};

use super::{Epoch, Guard, Journal, JournalError, Lsn, Mode, StreamId, Tenure, seal_and_head};

/// Bind the RTDB tenure port to one stream on an existing Logkeeper session.
/// A separate writer residence opens its own Logkeeper handle before binding it.
/// Use the raw journal handle for terminal maintenance and original error details.
pub struct StreamLog {
    session: Arc<dyn Journal>,
    stream: StreamId,
}

impl StreamLog {
    pub fn new(session: Arc<dyn Journal>, stream: StreamId) -> Self {
        Self { session, stream }
    }
}

impl FencedLog for StreamLog {
    type Batch = Vec<Bytes>;

    fn claim(&self, epoch: RtdbEpoch) -> PortFuture<'_, Result<Pos, ClaimRefusal>> {
        self.claim_guarded(epoch, RtdbGuard::None)
    }

    fn append<'a>(
        &'a self,
        epoch: RtdbEpoch,
        at: Pos,
        batch: &'a Self::Batch,
    ) -> PortFuture<'a, Result<Pos, AppendError>> {
        Box::pin(async move {
            self.session
                .append(self.stream, Epoch(epoch.0), Lsn(at.0), batch.clone())
                .await
                .map(|pos| Pos(pos.0))
                .map_err(append_error)
        })
    }

    fn head_lin(&self, epoch: RtdbEpoch) -> PortFuture<'_, Result<Head, HeadError>> {
        Box::pin(async move {
            let view = self
                .session
                .head(self.stream, Mode::Linearizable)
                .await
                .map_err(|_| HeadError::Unavailable)?;
            Ok(Head {
                head: Pos(view.head.0),
                epoch: RtdbEpoch(view.epoch.map_or(0, |epoch| epoch.0)),
                tenure: view.tenure.map(tenure_kind),
                mine: !view.ended
                    && view.mine
                    && view.epoch == Some(Epoch(epoch.0))
                    && view.tenure == Some(Tenure::Writer),
                ended: view.ended,
            })
        })
    }
}

impl TerminalLog for StreamLog {
    fn claim_guarded(
        &self,
        epoch: RtdbEpoch,
        guard: RtdbGuard,
    ) -> PortFuture<'_, Result<Pos, ClaimRefusal>> {
        let guard = match guard {
            RtdbGuard::None => Guard::None,
            RtdbGuard::Quiet { ms } => Guard::Quiet { ms },
        };
        Box::pin(async move {
            seal_and_head(self.session.as_ref(), self.stream, Epoch(epoch.0), guard)
                .await
                .map(|(cover, _)| Pos(cover.0))
                .map_err(claim_refusal)
        })
    }

    fn end(&self, epoch: RtdbEpoch, size: Pos) -> PortFuture<'_, Result<(), AppendError>> {
        Box::pin(async move {
            self.session
                .end(self.stream, Epoch(epoch.0), Lsn(size.0))
                .await
                .map_err(append_error)
        })
    }
}

fn tenure_kind(tenure: Tenure) -> TenureKind {
    match tenure {
        Tenure::Writer => TenureKind::Writer,
        Tenure::Custody => TenureKind::Custody,
    }
}

fn claim_refusal(error: JournalError) -> ClaimRefusal {
    match error {
        JournalError::Fenced { current, tenure } => ClaimRefusal::Fenced(Promise {
            current: RtdbEpoch(current.0),
            tenure: tenure_kind(tenure),
        }),
        JournalError::Active { .. } => ClaimRefusal::Active,
        JournalError::Ended { .. } => ClaimRefusal::Ended,
        _ => ClaimRefusal::Unavailable,
    }
}

fn append_error(error: JournalError) -> AppendError {
    match error {
        JournalError::Fenced { current, tenure } => AppendError::Fenced(Promise {
            current: RtdbEpoch(current.0),
            tenure: tenure_kind(tenure),
        }),
        JournalError::Conflict { .. } => AppendError::Conflict,
        JournalError::Full => AppendError::Full,
        JournalError::Ended { .. } => AppendError::Ended,
        _ => AppendError::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use kernel_contract::next::{Genesis, Identity, MemoryJournal};

    use super::*;

    #[tokio::test]
    async fn terminal_log_keeps_terminal_head_and_refuses_a_serving_claim() {
        let memory = MemoryJournal::default();
        let identity = Identity::from_static("urn:logkeeper:client:port");
        let writer = Arc::new(memory.handle(identity.clone()));
        let stream = writer
            .create(Genesis::new(Bytes::from_static(b"terminal-port")))
            .await
            .unwrap();
        let port = StreamLog::new(writer, stream);
        let epoch = RtdbEpoch(1);
        assert_eq!(port.claim(epoch).await, Ok(Pos(0)));
        assert!(port.head_lin(epoch).await.unwrap().mine);
        assert!(!port.head_lin(RtdbEpoch(0)).await.unwrap().mine);
        assert_eq!(
            port.append(epoch, Pos(1), &vec![Bytes::from_static(b"record")])
                .await,
            Ok(Pos(1))
        );
        assert_eq!(port.end(epoch, Pos(0)).await, Err(AppendError::Conflict));
        assert_eq!(port.end(epoch, Pos(1)).await, Ok(()));
        let terminal = port.head_lin(epoch).await.unwrap();
        assert!(terminal.ended);
        assert!(!terminal.mine);
        assert_eq!(terminal.head, Pos(1));

        let next = RtdbEpoch(2);
        let successor = StreamLog::new(Arc::new(memory.handle(identity)), stream);
        assert_eq!(successor.claim(next).await, Err(ClaimRefusal::Ended));
        let terminal = successor.head_lin(next).await.unwrap();
        assert!(terminal.ended);
        assert_eq!(terminal.head, Pos(1));
    }

    #[tokio::test]
    async fn quiet_refusal_is_active_and_conflicting_epoch_is_fenced() {
        let memory = MemoryJournal::default();
        let identity = Identity::from_static("urn:logkeeper:client:port");
        let holder = Arc::new(memory.handle(identity.clone()));
        let stream = holder
            .create(Genesis::new(Bytes::from_static(b"guard-port")))
            .await
            .unwrap();
        let holder = StreamLog::new(holder, stream);
        assert_eq!(holder.claim(RtdbEpoch(1)).await, Ok(Pos(0)));

        let successor = StreamLog::new(Arc::new(memory.handle(identity)), stream);
        assert_eq!(
            successor.claim(RtdbEpoch(1)).await,
            Err(ClaimRefusal::Fenced(Promise {
                current: RtdbEpoch(1),
                tenure: TenureKind::Writer
            }))
        );
        assert_eq!(
            successor
                .claim_guarded(RtdbEpoch(2), RtdbGuard::Quiet { ms: u64::MAX })
                .await,
            Err(ClaimRefusal::Active)
        );
        assert!(holder.head_lin(RtdbEpoch(1)).await.unwrap().mine);
    }
}
