//! Concrete ports over a placed database attachment.

#[cfg(test)]
mod batches;
mod held_query_delivery;
mod multi;

pub use held_query_delivery::HeldQueryDelivery;
pub use multi::{Attachment, CustodyPort, FeedPort, HealthPort, LifecyclePort, MultiFollower, QueryPort, StorePort, WritePort};

pub trait ServingAttachment: rtdb_cell::LocalAttachment {
    fn serving(&self) -> &Attachment;
}
