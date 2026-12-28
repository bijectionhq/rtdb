//! The roots this database's fork children pin: each `Fork` pins the parent root a child starts from, and the pin
//! stays in the folded state of every root that follows, so that a trim of the `Fork` record does not lose it. The
//! writer registers each pinned root with the domain's collector, and a `ForkReleased` drops the pin once the child
//! has a registered root of its own or has been disposed.

use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use imbl::OrdMap;

/// The parent root a fork child starts from: the position its `RootPublish` covers, and its top-page digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRoot {
    /// Physical location of the root whose authenticated frontier selects the logical cap.
    pub at: Lsn,
    pub root: [u8; 32],
}

/// Persistent pin state for one database's child forks.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ForkPins(OrdMap<[u8; 16], PinnedRoot>);

impl ForkPins {
    /// The root `child` pins, while its pin is held.
    pub fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.0.get(child).copied() }

    /// Every held pin, by child.
    pub fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_ {
        self.0.iter().map(|(child, pin)| (*child, *pin))
    }

    /// Pinning a child again at the same root is idempotent; another root for a pinned child faults.
    pub fn pin_fork(&mut self, child: [u8; 16], pin: PinnedRoot) -> Result<()> {
        match self.0.get(&child) {
            Some(existing) if *existing == pin => Ok(()),
            Some(_) => Err(Anomaly::from_code(crate::errors::FORK_PIN, "A fork names a child another fork already pinned")),
            None => {
                self.0.insert(child, pin);
                Ok(())
            }
        }
    }

    /// A released pin is gone; releasing one again, or one this fold never held, changes nothing.
    pub fn release_fork(&mut self, child: &[u8; 16]) { self.0.remove(child); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pin_is_held_until_released_and_a_repeat_at_another_root_faults() -> Result<()> {
        let child = [1; 16];
        let pin = PinnedRoot { at: Lsn(5), root: [1; 32] };
        assert_eq!(serde_json::to_value(pin).unwrap()["at"], 5);
        let mut held = ForkPins::default();
        held.pin_fork(child, pin)?;
        assert_eq!(held.fork_pin(&child), Some(pin));
        held.pin_fork(child, pin)?;
        assert_eq!(held.pin_fork(child, PinnedRoot { at: Lsn(6), ..pin }).unwrap_err().category(), AnomalyCategory::Fault);
        assert_eq!(held.fork_pin(&child), Some(pin));
        held.release_fork(&child);
        held.release_fork(&child);
        assert_eq!(held.fork_pins().count(), 0);
        Ok(())
    }

    #[test]
    fn more_than_1024_children_can_hold_unflushed_fork_pins() -> Result<()> {
        let mut held = ForkPins::default();
        for id in 1_u128..=1_025 {
            held.pin_fork(id.to_be_bytes(), PinnedRoot { at: Lsn(5), root: [1; 32] })?;
        }
        let pinned = held.clone();
        held.release_fork(&1_u128.to_be_bytes());
        assert_eq!(pinned.fork_pins().count(), 1_025);
        assert_eq!(held.fork_pins().count(), 1_024);
        Ok(())
    }
}
