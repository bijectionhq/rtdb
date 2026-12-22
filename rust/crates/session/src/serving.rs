//! Concrete ports over a placed database attachment.

mod held_query_delivery;
mod multi;

pub use held_query_delivery::HeldQueryDelivery;
pub use multi::{Attachment, FeedPort, FollowerQuery, QueryPort, ScopedChangePage, WritePort, WriteRead};
