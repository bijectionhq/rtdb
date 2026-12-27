//! The client of a hosted RTDB database.
//!
//! [`HostedDatabase`] answers `rtdb_client_api::Database` over `rtdb.data.v1`. This crate owns everything between the caller and
//! the cell: the connections, the second copy of a slow read, the order of submissions, the change feed and the retries.
//! `dev/architecture/client.md` states what it promises. It reads no clock of its own: time and randomness come with [`Effects`].
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod answers;
mod connections;
mod credentials;
mod database;
mod feed;
mod footprint;
mod hedge;
mod pipeline;
mod retry;
mod sketch;
#[cfg(test)]
mod test_clock;

pub use connections::{Connections, Effects, Origin};
pub use credentials::{Chain, Credentials, FixedCredentials};
pub use database::{HostedConfig, HostedDatabase};
