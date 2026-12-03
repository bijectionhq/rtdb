use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_types::{Anomaly, Result, kernel::Pos};
use tokio::sync::{mpsc, oneshot};

use crate::{ReplicaMetadata, appender::{AppendRequest, PendingWrite}, progress::term_ended};

/// The leader's next position on its replica log.
/// Every record the term appends reserves its position here before the work that depends on that position starts.
pub(crate) struct Sequencer { next: AtomicU64 }

impl Sequencer {
    pub(crate) fn starting_at(next: Pos) -> Arc<Self> { Arc::new(Self { next: AtomicU64::new(next.0) }) }

    fn take(&self) -> Result<Pos> {
        self.next.fetch_update(Ordering::AcqRel, Ordering::Acquire, |next| next.checked_add(1))
            .map(Pos)
            .map_err(|_| Anomaly::fault("rtdb.replication/positions-exhausted", "The replica log has no position left"))
    }

    /// Reserves `expected` only if nothing has been reserved since the appender last caught up: an idle heartbeat
    /// never takes a position a record is waiting for.
    pub(crate) fn take_if_next(&self, expected: Pos) -> Option<Pos> {
        let next = expected.0.checked_add(1)?;
        self.next.compare_exchange(expected.0, next, Ordering::AcqRel, Ordering::Acquire).ok().map(|_| expected)
    }
}

/// A position reserved for one record.
/// Filled, it is appended in position order; dropped unfilled, the appender completes it as a NoOp, so the log has
/// neither a gap nor a reordering.
pub(crate) struct Reservation {
    pos: Pos,
    appender: Option<mpsc::UnboundedSender<AppendRequest>>,
}

impl Reservation {
    pub(crate) fn take(sequencer: &Sequencer, appender: &mpsc::UnboundedSender<AppendRequest>) -> Result<Self> {
        Ok(Self { pos: sequencer.take()?, appender: Some(appender.clone()) })
    }

    pub(crate) fn pos(&self) -> Pos { self.pos }

    pub(crate) fn fill(mut self, write: Arc<PendingWrite>, durable: Option<oneshot::Sender<Result<ReplicaMetadata>>>) -> Result<()> {
        let appender = self.appender.take().ok_or_else(term_ended)?;
        appender.send(AppendRequest { pos: self.pos, write: Some(write), durable }).map_err(|_| term_ended())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(appender) = self.appender.take() {
            let _ = appender.send(AppendRequest { pos: self.pos, write: None, durable: None });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_heartbeat_takes_the_next_position_only_while_nothing_else_has() {
        let sequencer = Sequencer::starting_at(Pos(5));
        assert_eq!(sequencer.take_if_next(Pos(5)), Some(Pos(5)));
        assert_eq!(sequencer.take().unwrap(), Pos(6));
        assert_eq!(sequencer.take_if_next(Pos(6)), None);
        assert_eq!(sequencer.take_if_next(Pos(7)), Some(Pos(7)));
    }

    #[tokio::test]
    async fn an_unfilled_reservation_is_completed_at_its_position() {
        let sequencer = Sequencer::starting_at(Pos(1));
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let first = Reservation::take(&sequencer, &sender).unwrap();
        let second = Reservation::take(&sequencer, &sender).unwrap();
        assert_eq!((first.pos(), second.pos()), (Pos(1), Pos(2)));
        drop(second);
        let abandoned = receiver.recv().await.unwrap();
        assert_eq!(abandoned.pos, Pos(2));
        assert!(abandoned.write.is_none());
        drop(first);
        assert_eq!(receiver.recv().await.unwrap().pos, Pos(1));
    }
}
