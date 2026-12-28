//! Domain-level policy ports supplied at database open and read by the ordered pipeline.

use std::sync::Arc;

use rtdb_tx_contract::reservation::Limits;
pub use rtdb_tx_contract::writer_ports::{ReservationLimitsReader, RestoreTimeFenceReader};

#[derive(Clone)]
pub enum ReservationPolicy {
    Fixed(Option<Limits>),
    Controlled(Arc<dyn ReservationLimitsReader>),
}
