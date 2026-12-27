//! The client of a hosted RTDB database.
//!
//! [`HostedDatabase`] answers `rtdb_client_api::Database` over `rtdb.data.v1`, [`InterestHub`] shares one change feed among all that
//! a process follows, and [`AdminClient`] gives the orders of `rtdb.admin.v1`. This crate owns everything between the caller and
//! the cell: the connections, the second copy of a slow read, the order of submissions, the change feed and the retries.
//! [`HostedArchive`] answers `rtdb_client_api::archive::ArchiveSource` for the custodian of a copy.
//! `dev/architecture/client.md` states what it promises. It reads no clock of its own: time and randomness come with [`Effects`].
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admin;
mod answers;
mod archive;
mod arrow;
mod capabilities;
mod connections;
mod credentials;
mod database;
mod evidence;
mod feed;
mod footprint;
mod hedge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hedge_step;
mod interests;
mod pipeline;
mod retry;
mod session;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
mod window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod watch;
mod sketch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_step;
#[cfg(test)]
mod test_clock;

pub use archive::{HostedArchive, StatingPool};
pub use arrow::{ArrowPage, ArrowPages, ArrowScan, Custody, ERROR_HEADER, Fetched, FromRows, ReadError, ReadStatus, read_arrow_stream};
pub use capabilities::Capabilities;
pub use connections::{Channels, Connections, Effects, Origin};
pub use credentials::{Chain, Credentials, FixedCredentials, narrow_read_token};
pub use rtdb_trust::capability::ReadGrant;
pub use admin::AdminClient;
pub use database::{Binding, HostedConfig, HostedDatabase, SpeculativeCut};
pub use evidence::WriterEvidence;
pub use interests::{Followed, FollowedPage, Follower, InterestHub, Subscription, Touched, Wake};
pub use session::DatabaseSession;
pub use window::{FeedRecovery, FeedWindow};
pub use window_step::{PageStep, Registration};
pub use footprint::Footprint as SubmissionFootprint;
pub use pipeline::{Pipeline as SubmissionQueue, Place as SubmissionTurn};
pub use hedge::{HedgeEvent, Hedges as ExactReads};
pub use hedge_step::{Answer as ReadDisposition, Copied as ReadCopy};
