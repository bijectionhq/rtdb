//! The roots this database's fork children pin: each `Fork` pins the parent root a child starts from, and the pin
//! stays in the folded state of every root that follows, so that a trim of the `Fork` record does not lose it. The
//! writer registers each pinned root with the domain's collector, and a `ForkReleased` drops the pin once the child
//! has a registered root of its own or has been disposed.

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::retention::Retention;

/// The parent root a fork child starts from: the position its `RootPublish` covers, and its top-page digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRoot {
    /// A log position, the root's object name, as a `Fork` record's `at` is; not the version a `ForkMaterialized` names
    /// (engine audit A10, A11).
    pub at: u64,
    pub root: [u8; 32],
}

impl Retention {
    /// The root `child` pins, while its pin is held.
    pub fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.fork_pins.get(child).copied() }

    /// Every held pin, by child.
    pub fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_ {
        self.fork_pins.iter().map(|(child, pin)| (*child, *pin))
    }

    /// Pinning a child again at the same root is idempotent; another root for a pinned child faults.
    pub(super) fn pin_fork(&mut self, child: [u8; 16], pin: PinnedRoot) -> Result<()> {
        match self.fork_pins.get(&child) {
            Some(existing) if *existing == pin => Ok(()),
            Some(_) => Err(Anomaly::new(AnomalyCategory::Fault, "rtdb/fork-pin", "A fork names a child another fork already pinned")),
            None => {
                self.fork_pins.insert(child, pin);
                Ok(())
            }
        }
    }

    /// A released pin is gone; releasing one again, or one this fold never held, changes nothing.
    pub(super) fn release_fork(&mut self, child: &[u8; 16]) { self.fork_pins.remove(child); }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{error::{AnomalyCategory, Result}, timestamp::Timestamp, position::WireBasis as Basis};

    use super::*;
    use crate::meta::fold_meta::{FoldMeta, FoldMetaEffect};
    use rtdb_log::applied_cut::Cut;

    fn pinned(child: u8, at: u64) -> FoldMetaEffect {
        FoldMetaEffect::ForkPinned { child: [child; 16], pin: PinnedRoot { at, root: [child; 32] } }
    }

    fn meta() -> FoldMeta {
        FoldMeta::new([8; 16]).advance(Cut { basis: Basis::new([8; 16], 1), system_time: Timestamp(1) }).unwrap()
    }

    #[test]
    fn a_pin_is_held_until_released_and_a_repeat_at_another_root_faults() -> Result<()> {
        let held = meta().apply(pinned(1, 5))?;
        assert_eq!(held.retention().fork_pin(&[1; 16]), Some(PinnedRoot { at: 5, root: [1; 32] }));
        assert!(held.apply(pinned(1, 5)).is_ok(), "the same pin again is idempotent");
        assert_eq!(held.apply(pinned(1, 6)).unwrap_err().category, AnomalyCategory::Fault);
        let released = held.apply(FoldMetaEffect::ForkReleased { child: [1; 16] })?;
        assert_eq!(released.retention().fork_pins().count(), 0);
        assert!(released.apply(FoldMetaEffect::ForkReleased { child: [1; 16] }).is_ok(), "a second release changes nothing");
        Ok(())
    }

    #[test]
    fn more_than_1024_children_can_hold_unflushed_fork_pins() -> Result<()> {
        let mut held = meta();
        for id in 1_u128..=1_025 {
            held = held.apply(FoldMetaEffect::ForkPinned {
                child: id.to_be_bytes(), pin: PinnedRoot { at: 5, root: [1; 32] },
            })?;
        }
        assert_eq!(held.retention().fork_pins().count(), 1_025);
        held = held.apply(FoldMetaEffect::ForkReleased { child: 1_u128.to_be_bytes() })?;
        assert_eq!(held.retention().fork_pins().count(), 1_024);
        Ok(())
    }
}
