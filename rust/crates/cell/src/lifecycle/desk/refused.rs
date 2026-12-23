//! A refused order, and what is known of its key.

use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, OutcomeEffect};

/// The refusal of an order. An [`Anomaly`] speaks of one attempt. This also says whether any attempt under the key can have
/// taken effect. That stays open unless the process knows better, so every anomaly converts into an open refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRefused {
    error: Anomaly,
    unrecorded: bool,
}

impl OrderRefused {
    /// `error` refused an order, and nothing was ever recorded under its key. An error that leaves its own attempt open stays open.
    pub fn unrecorded(error: Anomaly) -> Self {
        let unrecorded = error.effect() == OutcomeEffect::NotApplied;
        Self { error, unrecorded }
    }

    /// Whether nothing was ever recorded under the key of the order.
    pub fn is_unrecorded(&self) -> bool { self.unrecorded }

    /// The same refusal, where an earlier attempt can have taken effect.
    pub fn open(self) -> Self { Self { unrecorded: false, ..self } }
}

impl From<Anomaly> for OrderRefused {
    fn from(error: Anomaly) -> Self { Self { error, unrecorded: false } }
}

impl From<OrderRefused> for Anomaly {
    fn from(refused: OrderRefused) -> Self { refused.error }
}

impl std::ops::Deref for OrderRefused {
    type Target = Anomaly;

    fn deref(&self) -> &Anomaly { &self.error }
}

/// Where a receipt of an order can lie. A receipt stays in the pool that wrote it when the database moves.
#[derive(Clone, Copy, Debug)]
pub(super) enum ReceiptHome {
    /// The order names the pool itself.
    Pool,
    /// The order bears this database, which has no route before.
    Birth(Db),
    /// The order acts on this routed database.
    Routed(Db),
}
