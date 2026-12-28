//! When the residency next has to look at each database.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_step;

use std::collections::BTreeSet;

use deadlines_step::{DeadlineScheduleAction, deadline_schedule_action};
use tokio::time::Instant;

/// The deadlines of the databases a node holds, in time order and kept in step with the slot of each key.
#[derive(Debug)]
pub struct Deadlines<K> {
    order: BTreeSet<(Instant, K)>,
}

impl<K> Default for Deadlines<K> {
    fn default() -> Self {
        Self { order: BTreeSet::new() }
    }
}

impl<K: Ord + Copy> Deadlines<K> {
    pub fn schedule(&mut self, key: K, slot: &mut Option<Instant>, at: Instant) -> bool {
        let action = deadline_schedule_action(slot.is_some(), slot.is_some_and(|current| current <= at));
        match action {
            DeadlineScheduleAction::KeepCurrent => return false,
            DeadlineScheduleAction::Replace => {
                if let Some(current) = *slot { self.order.remove(&(current, key)); }
            }
            DeadlineScheduleAction::Insert => {}
        }
        *slot = Some(at);
        self.order.insert((at, key));
        self.order.first() == Some(&(at, key))
    }

    pub fn unschedule(&mut self, key: K, slot: &mut Option<Instant>) {
        if let Some(current) = slot.take() {
            self.order.remove(&(current, key));
        }
    }

    pub fn next(&self) -> Option<Instant> {
        self.order.first().map(|(at, _)| *at)
    }

    pub fn take_due(&mut self, now: Instant) -> Vec<K> {
        let mut due = Vec::new();
        while let Some(&(at, key)) = self.order.first() {
            if at > now {
                break;
            }
            self.order.pop_first();
            due.push(key);
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn in_memory_deadlines_queue_visits_only_due_keys() {
        let start = Instant::now();
        let second = Duration::from_secs(1);
        let park = start + Duration::from_secs(300);
        let mut queue = Deadlines::default();
        let mut slots = vec![None; 10];
        for key in 0..10 {
            let at = if key < 3 { start + second } else { park };
            assert_eq!(queue.schedule(key, &mut slots[key], at), key == 0);
        }
        assert!(queue.take_due(start).is_empty());
        assert_eq!(queue.take_due(start + second), vec![0, 1, 2]);
        assert_eq!(queue.next(), Some(park));
    }
}
