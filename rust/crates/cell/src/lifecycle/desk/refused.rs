//! A refused order, and what is known of its key.

use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, MayStand, OutcomeEffect};

/// The refusal of an order. An [`Anomaly`] speaks of one attempt. This also says whether any attempt under the key was
/// recorded until this refusal. That stays open unless the process knows better, so every anomaly converts into an open refusal.
/// Another send that is still under way can do the order later. Only [`OrderRefused::given_up`] excludes that.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRefused {
    error: Anomaly,
    without_effect: bool,
}

impl OrderRefused {
    /// `error` refused an order, and nothing was recorded under its key until then. An error that leaves its own attempt open stays open.
    pub fn unrecorded(error: Anomaly) -> Self {
        let without_effect = error.effect() == OutcomeEffect::NotApplied;
        Self { error, without_effect }
    }

    /// `error` refused an order whose object was given up before any attempt took effect, so none ever will.
    pub fn given_up(error: Anomaly) -> Self { Self { error, without_effect: true } }

    /// Whether no attempt under the key of the order had taken effect by the time of this refusal.
    pub fn is_without_effect(&self) -> bool { self.without_effect }

    /// The same refusal for a caller that may not learn which database still needs a pool.
    pub fn without_pool_database(self) -> Self { Self { error: self.error.without_pool_database(), ..self } }

    /// The same refusal, where an earlier attempt can have taken effect.
    pub fn open(self) -> Self { Self { without_effect: false, ..self } }
}

impl From<Anomaly> for OrderRefused {
    fn from(error: Anomaly) -> Self { Self { error, without_effect: false } }
}

impl From<MayStand> for OrderRefused {
    fn from(failed: MayStand) -> Self { Anomaly::from(failed).into() }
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
