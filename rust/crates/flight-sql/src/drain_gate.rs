//! The gate that the service's calls pass, so that it can stop once the last of them has left.
//!
//! One step looks whether the gate is open and counts the entrant. A check in one step and a count in the next would let
//! a call in after the gate was seen drained. The gate decides and does not wait: its owner keeps it under a lock.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drain_gate_step;
use drain_gate_step as step;

/// Whether calls may still enter, and how many are inside.
#[derive(Debug, Default)]
pub(crate) struct DrainGate {
    closed: bool,
    inside: u64,
}

/// One call's place inside a [`DrainGate`]. It is not `Clone`, so it is given back at most once.
#[must_use]
#[derive(Debug)]
pub(crate) struct GateEntry(());

impl DrainGate {
    /// Lets one more in and counts it, or refuses it: a closed gate never opens again.
    pub(crate) fn admit(&mut self) -> Option<GateEntry> {
        self.inside = step::entered(self.closed, self.inside)?;
        Some(GateEntry(()))
    }

    /// Takes back an entry that this gate gave.
    pub(crate) fn leave(&mut self, GateEntry(()): GateEntry) {
        self.inside = step::after_leaving(self.inside);
    }

    /// Lets nobody in from now on.
    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    pub(crate) fn inside(&self) -> u64 {
        self.inside
    }

    /// Whether the gate is closed and everyone it let in has left. An open gate with nobody inside has not drained.
    pub(crate) fn drained(&self) -> bool {
        step::is_drained(self.closed, self.inside)
    }
}

#[cfg(test)]
mod tests {
    use super::DrainGate;

    #[test]
    fn a_closed_gate_drains_when_the_last_entry_is_given_back() {
        let mut gate = DrainGate::default();
        let first = gate.admit().unwrap();
        let second = gate.admit().unwrap();
        gate.close();
        assert!(gate.admit().is_none());
        gate.leave(first);
        assert!(!gate.drained());
        assert_eq!(gate.inside(), 1);
        gate.leave(second);
        assert!(gate.drained());
        assert!(gate.admit().is_none());
    }

    #[test]
    fn an_open_gate_with_nobody_inside_has_not_drained() {
        let mut gate = DrainGate::default();
        assert!(!gate.drained());
        let entry = gate.admit().unwrap();
        gate.leave(entry);
        assert!(!gate.drained());
        gate.close();
        assert!(gate.drained());
    }

    #[test]
    fn a_full_gate_refuses_without_losing_count() {
        let mut gate = DrainGate { closed: false, inside: u64::MAX };
        assert!(gate.admit().is_none());
        assert_eq!(gate.inside(), u64::MAX);
    }
}
