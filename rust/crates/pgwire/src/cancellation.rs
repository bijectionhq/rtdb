//! Authenticated connections and their current cancellation targets.

use std::{collections::BTreeMap, sync::{Arc, Mutex, Weak}};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(crate) struct CancellationRegistry { slots: Mutex<BTreeMap<i32, (i32, Weak<CancellationSlot>)>>, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>> }
impl CancellationRegistry {
    pub(crate) fn new(observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>) -> Self {
        Self { slots: Mutex::new(BTreeMap::new()), observer }
    }

    pub(crate) fn active(&self) -> usize {
        self.slots.lock().unwrap_or_else(|error| error.into_inner()).len()
    }

    /// The next connection identifier: positive, and past `process` until the identifiers wrap. One still registered is
    /// skipped, so a long-lived listener never runs out and never gives two sessions the same one.
    pub(crate) fn unused_after(&self, process: i32) -> i32 {
        let slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        let mut next = process;
        loop {
            next = next.checked_add(1).unwrap_or(1);
            if !slots.contains_key(&next) { return next; }
        }
    }
    /// `secret` is what BackendKeyData gave this session's client, and only a CancelRequest that states it cancels.
    pub fn register(self: &Arc<Self>, process: i32, secret: i32) -> Registration { let slot = Arc::new(CancellationSlot::default()); self.slots.lock().unwrap_or_else(|error| error.into_inner()).insert(process, (secret, Arc::downgrade(&slot))); Registration { process, slot, registry: Arc::clone(self) } }
    /// Cancels what `process` runs, if `secret` is that session's. A CancelRequest arrives on a connection of its own that
    /// never authenticates, and identifiers are consecutive, so the secret is all that tells the session's client from
    /// anyone else who can connect. A wrong one is not answered.
    pub fn cancel(&self, process: i32, secret: i32) { if let Some(slot) = self.slots.lock().unwrap_or_else(|error| error.into_inner()).get(&process).filter(|(expected, _)| *expected == secret).and_then(|(_, slot)| slot.upgrade()) { if let Some(observer) = &self.observer { observer.connection_event(rtdb_observe::ConnectionEvent::Cancelled); } slot.cancel(); } }
}
pub(crate) struct Registration { process: i32, pub slot: Arc<CancellationSlot>, registry: Arc<CancellationRegistry> }
impl Drop for Registration { fn drop(&mut self) { self.registry.slots.lock().unwrap_or_else(|error| error.into_inner()).remove(&self.process); } }
#[derive(Default)]
struct CancellationState { current: Option<CancellationToken>, peer_closed: bool }
#[derive(Default)]
pub(crate) struct CancellationSlot(Mutex<CancellationState>);
impl CancellationSlot {
    pub fn enter(self: &Arc<Self>, token: &CancellationToken) -> ActiveQuery { let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner()); if state.peer_closed { token.cancel(); } state.current = Some(token.clone()); ActiveQuery(Arc::clone(self)) }
    fn cancel(&self) { if let Some(token) = self.0.lock().unwrap_or_else(|error| error.into_inner()).current.as_ref() { token.cancel(); } }
    pub fn peer_closed(&self) { let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner()); state.peer_closed = true; if let Some(token) = &state.current { token.cancel(); } }
}
pub(crate) struct ActiveQuery(Arc<CancellationSlot>);
impl Drop for ActiveQuery { fn drop(&mut self) { self.0.0.lock().unwrap_or_else(|error| error.into_inner()).current = None; } }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_targets_only_the_registered_active_query_and_does_not_latch() {
        let registry = Arc::new(CancellationRegistry::default());
        let registration = registry.register(7, 99);
        let first = CancellationToken::new(); let active = registration.slot.enter(&first);
        registry.cancel(8, 99); assert!(!first.is_cancelled());
        registry.cancel(7, 0); registry.cancel(7, 98); assert!(!first.is_cancelled(), "only the session's secret cancels");
        registry.cancel(7, 99); assert!(first.is_cancelled()); drop(active);
        let second = CancellationToken::new(); let active = registration.slot.enter(&second);
        assert!(!second.is_cancelled()); drop(registration);
        registry.cancel(7, 99); assert!(!second.is_cancelled()); drop(active);
    }

    #[test]
    fn connection_identifiers_wrap_and_skip_the_registered() {
        let registry = Arc::new(CancellationRegistry::default());
        let _long_lived = registry.register(1, 5);
        assert_eq!(registry.unused_after(0), 2);
        assert_eq!(registry.unused_after(i32::MAX), 2);
        assert_eq!(registry.unused_after(i32::MAX - 1), i32::MAX);
    }

    #[test]
    fn peer_disconnect_cancels_current_and_later_queued_query_work() {
        let slot = Arc::new(CancellationSlot::default());
        let first = CancellationToken::new(); let active = slot.enter(&first);
        slot.peer_closed(); assert!(first.is_cancelled()); drop(active);
        let queued = CancellationToken::new(); let _active = slot.enter(&queued); assert!(queued.is_cancelled());
    }
}
