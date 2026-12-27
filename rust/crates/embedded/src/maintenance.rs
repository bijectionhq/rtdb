//! Passive maintenance of a registered database. One turn performs at most
//! one physical rotation. The host supplies its lock, retained projection,
//! witnessed time and executor. No callback survives a turn.
use std::time::Duration;

const FIRST: Duration = Duration::from_secs(1);
const LAST: Duration = Duration::from_secs(60);

/// Why retention may need to move even when no new image is due.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Probe {
    OutstandingErase,
    Capacity,
}

/// A full image must wait for a change to the journal. Other failures
/// (e.g. transient I/O) may be retried on the same sequence.
pub enum Failure<E> {
    Capacity(E),
    Other(E),
}

/// State belongs to a single worker, never shared across openings.
pub struct Maintenance {
    blocked_at: Option<u64>,
    delay: Duration,
}

impl Default for Maintenance {
    fn default() -> Self { Self { blocked_at: None, delay: FIRST } }
}

impl Maintenance {
    /// Inspect before collecting. A physical rotation can discharge an erase
    /// without advancing the floor. After a capacity failure, first try to
    /// release history and avoid recapturing an unchanged journal.
    pub fn turn<E>(
        &mut self,
        due: impl Fn() -> Result<Option<u64>, E>,
        collect: impl Fn(Probe) -> Result<u64, E>,
        checkpoint: impl FnOnce() -> Result<(), Failure<E>>,
    ) -> (Duration, Result<(), E>) {
        let work = (|| {
            if let Some(at) = self.blocked_at {
                if collect(Probe::Capacity)? == at { return Ok(false); }
                self.blocked_at = None;
            }
            let at = match due()? {
                Some(at) => at,
                None => {
                    collect(Probe::OutstandingErase)?;
                    let Some(at) = due()? else { return Ok(false) };
                    at
                }
            };
            match checkpoint() {
                Ok(()) => Ok(true),
                Err(Failure::Capacity(error)) => {
                    self.blocked_at = Some(at);
                    Err(error)
                }
                Err(Failure::Other(error)) => Err(error),
            }
        })();
        let pause = self.delay;
        self.delay = if matches!(work, Ok(true)) { FIRST } else { (pause * 2).min(LAST) };
        (pause, work.map(|_| ()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn capacity_waits_for_a_changed_sequence_including_at_the_same_cut() {
        let mut worker = Maintenance::default();
        let rotations = Cell::new(0);
        let mut attempt = |at| worker.turn(|| Ok(Some(at)), |why| {
            assert_eq!(why, Probe::Capacity);
            Ok(at)
        }, || {
            rotations.set(rotations.get() + 1);
            if at == 4 { Err(Failure::Capacity("full")) } else { Ok(()) }
        });
        assert_eq!(attempt(4), (FIRST, Err("full")));
        assert_eq!(attempt(4), (FIRST * 2, Ok(())));
        assert_eq!(rotations.get(), 1);
        assert_eq!(attempt(5), (FIRST * 4, Ok(())));
        assert_eq!(attempt(6), (FIRST, Ok(())));
        assert_eq!(rotations.get(), 3);
    }

    #[test]
    fn a_released_hold_allows_a_rotation_on_the_same_turn() {
        let mut worker = Maintenance::default();
        let due = Cell::new(None);
        let copied = Cell::new(false);
        let (_, result) = worker.turn::<()>(|| Ok(due.get()), |why| {
            assert_eq!(why, Probe::OutstandingErase);
            due.set(Some(7));
            Ok(7)
        }, || { copied.set(true); Ok(()) });
        assert_eq!(result, Ok(()));
        assert!(copied.get());
    }
}
