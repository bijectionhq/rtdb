//! Concrete ports over a placed database attachment.

mod held_query_delivery;
mod multi;

pub use held_query_delivery::HeldQueryDelivery;
mod viewed_query_delivery;
pub use viewed_query_delivery::ViewedQueryDelivery;
pub use multi::{Attachment, FeedPort, FollowerQuery, QueryPort, ScopedChangePage, WritePort, WriteRead};
