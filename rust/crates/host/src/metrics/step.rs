#[path = "rollover_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rollover_step;
#[path = "carry_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carry_step;
#[path = "turn_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn_step;
#[path = "counter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counter_step;

use carry_step::reading;
use counter_step::{no_values, opened, pairs_rolled, reader_rolls, tallied, values_rolled};
use rollover_step::wrapping_sum;
use turn_step::{Observation, Turn, observation};

#[derive(Clone, Copy)]
pub(crate) struct Counter { total: f64, current: f64, previous: f64, position: i64 }
impl Counter {
    pub(crate) fn new(now: i64) -> Self {
        let Turn { previous, current, position } = opened(now, 0.0);
        Self { total: 0.0, current, previous, position }
    }
    pub(crate) fn add(&mut self, amount: u64) { self.total += amount as f64; self.current += amount as f64; }
    pub(crate) fn poll(&mut self, now: i64, closing: bool) {
        let Turn { previous, current, position } = values_rolled(self.position, now, closing, self.previous, self.current, 0.0);
        (self.previous, self.current, self.position) = (previous, current, position);
    }
    pub(crate) fn value(&mut self, now: i64, step: bool) -> f64 {
        if reader_rolls(step, self.position) { self.poll(now, false); }
        reading(step, self.previous, self.total)
    }
}

/// A step counter over a total its owner accumulates elsewhere: each observation adds what the total grew by since the last.
#[derive(Clone, Copy)]
pub(crate) struct ObservedCounter { observed: u64, counter: Counter }
impl ObservedCounter {
    pub(crate) fn new(now: i64) -> Self { Self { observed: 0, counter: Counter::new(now) } }
    pub(crate) fn observe(&mut self, total: u64) {
        let Observation { grown, highest } = observation(self.observed, total);
        self.counter.add(grown);
        self.observed = highest;
    }
    pub(crate) fn poll(&mut self, now: i64, closing: bool) { self.counter.poll(now, closing); }
    pub(crate) fn value(&mut self, now: i64, step: bool) -> f64 { self.counter.value(now, step) }
}

pub(crate) trait Number: Copy + Default { fn add(self, other: Self) -> Self; }
impl Number for i64 { fn add(self, other: Self) -> Self { wrapping_sum(self, other) } }
impl Number for f64 { fn add(self, other: Self) -> Self { self + other } }
pub(crate) struct Pair<T> { current: (i64, T), previous: (i64, T), position: i64 }
impl<T: Number> Pair<T> {
    pub(crate) fn new(now: i64) -> Self {
        let Turn { previous, current, position } = opened(now, no_values(T::default()));
        Self { current, previous, position }
    }
    pub(crate) fn add(&mut self, value: T) { self.current = tallied(self.current.0, self.current.1.add(value)); }
    pub(crate) fn poll(&mut self, now: i64, closing: bool) {
        let empty = no_values(T::default());
        let Turn { previous, current, position } = pairs_rolled(self.position, now, closing, self.previous, self.current, empty);
        (self.previous, self.current, self.position) = (previous, current, position);
    }
    pub(crate) fn value(&mut self, now: i64) -> (i64, T) { self.poll(now, false); self.previous }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn step_value_resets_on_missed_poll_while_step_tuple_retains_its_supplier_values() {
        let mut counter = Counter::new(0); let mut pair = Pair::<i64>::new(0);
        counter.add(3); pair.add(7);
        assert_eq!(counter.value(1, true), 0.0); assert_eq!(pair.value(1), (0, 0));
        assert_eq!(counter.value(120_001, true), 0.0); assert_eq!(pair.value(120_001), (0, 0));
        counter.add(2); pair.add(11);
        assert_eq!(counter.value(180_001, true), 2.0); assert_eq!(pair.value(180_001), (2, 18));
        assert_eq!(counter.value(180_002, false), 5.0);
    }
    #[test]
    fn an_observed_counter_steps_by_what_its_total_grew() {
        let mut counter = ObservedCounter::new(0);
        counter.observe(4);
        assert_eq!(counter.value(1, false), 4.0);
        counter.poll(60_001, false);
        counter.observe(4);
        counter.observe(7);
        assert_eq!(counter.value(120_001, true), 3.0);
        assert_eq!(counter.value(120_002, false), 7.0);
    }
    #[test]
    fn closing_rollover_exports_current_partial_step_and_backward_time_does_not_roll() {
        let mut counter = Counter::new(60_000); let mut pair = Pair::<f64>::new(60_000);
        counter.add(2); pair.add(0.25);
        assert_eq!(counter.value(0, true), 0.0); assert_eq!(pair.value(0), (0, 0.0));
        counter.poll(61_000, true); pair.poll(61_000, true);
        assert_eq!(counter.value(999_999, true), 2.0); assert_eq!(pair.value(999_999), (1, 0.25));
    }
}
