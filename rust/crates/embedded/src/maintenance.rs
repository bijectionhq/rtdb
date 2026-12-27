//! Passive maintenance of a registered database. One turn performs at most
//! one physical rotation. The host supplies its lock, retained projection,
//! witnessed time and executor. No callback survives a turn.
use std::time::Duration;

mod maintenance_step;

/// The shortest and the longest pause, in seconds.
const FIRST: u64 = 1;
const LAST: u64 = 60;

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

impl<E> Failure<E> {
    /// The error, and whether the image was full.
    fn into_parts(self) -> (bool, E) {
        match self {
            Self::Capacity(error) => (true, error),
            Self::Other(error) => (false, error),
        }
    }
}

/// State belongs to a single worker, never shared across openings.
pub struct Maintenance {
    blocked_at: Option<u64>,
    /// The next pause, in seconds.
    pause: u64,
}

impl Default for Maintenance {
    fn default() -> Self { Self { blocked_at: None, pause: FIRST } }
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
        let work = self.rotate(due, collect, checkpoint);
        let pause = self.pause;
        self.pause = maintenance_step::next_pause(matches!(work, Ok(true)), pause, FIRST, LAST);
        (Duration::from_secs(pause), work.map(|_| ()))
    }

    /// Whether a rotation was due and succeeded.
    fn rotate<E>(
        &mut self,
        due: impl Fn() -> Result<Option<u64>, E>,
        collect: impl Fn(Probe) -> Result<u64, E>,
        checkpoint: impl FnOnce() -> Result<(), Failure<E>>,
    ) -> Result<bool, E> {
        if let Some(blocked) = self.blocked_at {
            if maintenance_step::is_unchanged(blocked, collect(Probe::Capacity)?) { return Ok(false); }
            self.blocked_at = None;
        }
        let Some(at) = due_at(due, collect)? else { return Ok(false) };
        checkpoint().map(|()| true).map_err(|failure| {
            let (capacity, error) = failure.into_parts();
            self.blocked_at = maintenance_step::blocked_after(at, capacity);
            error
        })
    }
}

/// The sequence at which a rotation is due. Where none is, an outstanding erase can still make one due.
fn due_at<E>(
    due: impl Fn() -> Result<Option<u64>, E>, collect: impl Fn(Probe) -> Result<u64, E>,
) -> Result<Option<u64>, E> {
    if let Some(at) = due()? { return Ok(Some(at)); }
    collect(Probe::OutstandingErase)?;
    due()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    const FIRST: Duration = Duration::from_secs(super::FIRST);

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
