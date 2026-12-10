//! Concrete ports over a placed database attachment.

mod held_query_delivery;
mod multi;

pub use held_query_delivery::HeldQueryDelivery;
pub use multi::{AdapterLifecyclePort, Attachment, FeedPort, HealthPort, LifecyclePort, MultiFollower, QueryPort, WritePort};

pub trait ServingAttachment: rtdb_database::attached::LocalAttachment {
    fn serving(&self) -> &Attachment;
}
