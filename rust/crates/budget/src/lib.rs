//! Memory admission, allocation scopes, funded credit and weight-budgeted caches.
#![deny(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]

pub mod allocation;
pub mod arena;
pub mod credit;
pub mod fair;
pub mod future;
pub mod lru;
pub mod memory;
pub mod qos;
pub mod shares;
pub mod traffic_lane;
pub mod errors;
