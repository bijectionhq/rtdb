//! Passive suspension register for a locally ordered database.
//! A host retains its own evidence on the register and authenticates administrative orders.
//! The register owns the epoch, fence, and identity of the only resume still replayable.
pub mod recovery;

use serde::{Deserialize, Serialize};

pub trait Writer: Copy + Eq {
    fn epoch(self) -> u64;
    fn at_epoch(self, epoch: u64) -> Option<Self>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Standing<W, S, R> {
    writer: W,
    state: State<S, R>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum State<S, R> {
    Serving,
    Suspended(S),
    Resumed(R),
}

/// A change of order key does not change the suspension or the cut that was lifted.
#[derive(PartialEq, Eq)]
pub struct Lift<'a, W, C> {
    pub writer: W,
    pub suspension: [u8; 32],
    pub head: &'a C,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    Replaced,
    Suspended,
    Running,
    HeadMoved,
    Exhausted,
}

impl<W: Writer, S, R> Standing<W, S, R> {
    pub fn serving(writer: W) -> Self { Self { writer, state: State::Serving } }

    pub fn writer(&self) -> W { self.writer }

    pub fn held(&self) -> Option<&S> {
        match &self.state {
            State::Suspended(fence) => Some(fence),
            State::Serving | State::Resumed(_) => None,
        }
    }

    pub fn valid_image(&self, durable: bool, held: impl FnOnce(&S) -> bool, lifted: impl FnOnce(&R) -> bool) -> bool {
        match &self.state {
            State::Serving => true,
            State::Suspended(fence) => durable && held(fence),
            State::Resumed(receipt) => lifted(receipt),
        }
    }

    pub fn require_writer(&self, expected: W) -> Result<(), Refused> {
        if self.writer != expected { return Err(Refused::Replaced); }
        Ok(())
    }

    pub fn admit(&self, expected: W) -> Result<(), Refused> {
        self.require_writer(expected)?;
        if self.held().is_some() { return Err(Refused::Suspended); }
        Ok(())
    }

    pub fn suspend(&mut self, writer: W, receipt: S) -> Result<(), Refused> {
        self.admit(writer)?;
        self.state = State::Suspended(receipt);
        Ok(())
    }

    pub fn successor(&self) -> Result<W, Refused> {
        let epoch = self.writer.epoch().checked_add(1).ok_or(Refused::Exhausted)?;
        self.writer.at_epoch(epoch).ok_or(Refused::Exhausted)
    }

    /// Check replay before judging the usual retired-writer refusal.
    pub fn lifted_by<C: Eq>(&self, request: Lift<'_, W, C>, identity: fn(&R) -> Lift<'_, W, C>) -> Option<&R> {
        match &self.state {
            State::Resumed(receipt) if identity(receipt) == request => Some(receipt),
            State::Serving | State::Suspended(_) | State::Resumed(_) => None,
        }
    }

    /// A failed comparison or exhausted epoch leaves the standing suspension intact.
    pub fn resume<C: Eq>(
        &mut self, request: Lift<'_, W, C>, head: &C, key: fn(&S) -> [u8; 32], issue: impl FnOnce(&S, W) -> R,
    ) -> Result<R, Refused> where R: Clone {
        self.require_writer(request.writer)?;
        if request.head != head { return Err(Refused::HeadMoved); }
        let fence = self.held().ok_or(Refused::Running)?;
        if key(fence) != request.suspension { return Err(Refused::Suspended); }
        let writer = self.successor()?;
        let receipt = issue(fence, writer);
        *self = Self { writer, state: State::Resumed(receipt.clone()) };
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Copy, Clone, PartialEq, Eq, Debug)]
    pub(super) struct Epoch(pub(super) u64);
    impl Writer for Epoch {
        fn epoch(self) -> u64 { self.0 }
        fn at_epoch(self, epoch: u64) -> Option<Self> { Some(Self(epoch)) }
    }

    type Head = (u64, Option<i64>);
    type Receipt = (Epoch, [u8; 32], Head);

    #[test]
    fn only_a_matching_lift_advances_and_a_later_fence_forgets_the_resume() {
        let prior = Epoch(4);
        let mut standing = Standing::<_, _, Receipt>::serving(prior);
        let request = || Lift { writer: prior, suspension: [1; 32], head: &(7, Some(88)) };
        standing.suspend(prior, [1; 32]).unwrap();
        assert!(!standing.valid_image(false, |_| true, |_| true));
        assert_eq!(standing.admit(prior), Err(Refused::Suspended));
        assert_eq!(standing.resume(request(), &(7, None), |s| *s, |_, _| unreachable!()), Err(Refused::HeadMoved));
        let other = Lift { suspension: [2; 32], ..request() };
        assert_eq!(standing.resume(other, request().head, |s| *s, |_, _| unreachable!()), Err(Refused::Suspended));
        let receipt = standing.resume(request(), request().head, |s| *s, |s, _| (prior, *s, *request().head)).unwrap();
        fn identity(r: &Receipt) -> Lift<'_, Epoch, Head> {
            Lift { writer: r.0, suspension: r.1, head: &r.2 }
        }
        assert_eq!(standing.admit(prior), Err(Refused::Replaced));
        assert_eq!(standing.writer(), Epoch(5));
        assert_eq!(standing.lifted_by(request(), identity), Some(&receipt));
        assert!(standing.lifted_by(Lift { head: &(7, None), ..request() }, identity).is_none());
        standing.suspend(Epoch(5), [3; 32]).unwrap();
        assert!(standing.lifted_by(request(), identity).is_none());
    }

    #[test]
    fn exhaustion_keeps_the_held_receipt() {
        let writer = Epoch(u64::MAX);
        let mut standing = Standing::<_, _, ()>::serving(writer);
        standing.suspend(writer, [1; 32]).unwrap();
        let lift = Lift { writer, suspension: [1; 32], head: &7 };
        assert_eq!(standing.resume(lift, &7, |s| *s, |_, _| ()), Err(Refused::Exhausted));
        assert_eq!(standing.held(), Some(&[1; 32]));
    }
}
