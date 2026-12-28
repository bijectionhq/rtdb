//! The client of a hosted RTDB database.
//!
//! [`HostedDatabase`] answers `rtdb_client_api::Database` over `rtdb.v1.tables`, [`InterestHub`] shares one change feed among all that
//! a process follows, and [`AdminClient`] gives the orders of `rtdb.admin.v1`. This crate owns everything between the caller and
//! the cell: the connections, the second copy of a slow read, the order of submissions, the change feed and the retries.
//! It also answers `rtdb_client_api::AnalyticalReader`, and passes on the Arrow of the cell.
//! [`evidence`] judges what a cell signed, also long after: a caller names its [`CellTrustAnchors`] and no other crate of RTDB's history.
//! `dev/architecture/client.md` states what it promises. It reads no clock of its own: time and randomness come with [`Effects`].
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admin;
pub use rtdb_client_api as api;
pub use rtdb_domain::names::{CellName, PoolName, RootId};
mod answers;
mod arrow;
mod caller;
mod capabilities;
mod connections;
mod credentials;
mod database;
pub mod evidence;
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
mod watch;
mod sketch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_step;
#[cfg(test)]
mod test_clock;

pub use arrow::{ERROR_HEADER, ReadError, ReadStatus};
pub use caller::{AccessVerb, DatabaseGrant, EffectiveCapabilities, Reach, Right, RightSet};
pub use capabilities::Capabilities;
pub use connections::{Connections, Effects, Origin};
pub use credentials::{BearerToken, Credentials, FixedCredentials};
/// The network and the TLS that an [`Origin`] is made of.
pub use rtdb_net::{MemoryNetwork, Network, TcpNetwork};
pub use rtdb_outbound::{ClientIdentity, TransportSecurity};
pub use rtdb_trust::receipt_namespace::OwnerId;
pub use admin::{AdminClient, RestoredDatabase};
pub use database::{HostedConfig, HostedDatabase, SpeculativeCut};
pub use evidence::{CellTrustAnchors, EvidenceVerifier, HandleEvidence, PoolKey};
pub use interests::{Followed, FollowedPage, Follower, HeadWatch, InterestHub, MultiFollower, Perishable, RowUpdate, RowWatch, Subscription, Touched, ViewSubscription, Wake};
use session::DatabaseSession;
use window::FeedWindow;
use window_step::{PageStep, Registration};
use footprint::Footprint as SubmissionFootprint;
use pipeline::{Pipeline as SubmissionQueue, Place as SubmissionTurn};

pub use rtdb_client_api::{Database, Pin, PinClass, PinLease, RetryKey, STORAGE_CONTRACT_VERSION, storage_fingerprint};
