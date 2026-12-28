//! RTDB grants, injected network ports and response budgets for shared outbound clients.
//! The typed instance metadata grant always uses its fixed socket.
#![forbid(unsafe_code)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(feature = "aws")]
mod aws;
#[cfg(feature = "http")]
pub mod binding;
pub mod connector;
pub mod egress;
#[cfg(feature = "grpc")]
pub mod grpc;
#[cfg(feature = "http")]
pub mod http_client;
pub mod infrastructure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod outbound_step;
pub mod refresh;
pub mod security;
#[cfg(feature = "test-support")]
pub mod test_support;
pub mod timeout;
pub mod errors;

pub use connector::External;
#[cfg(feature = "aws")]
pub use aws::{AwsHttpClient, AwsScope};
pub use egress::{Destination, DestinationScheme, EgressPolicy};
#[cfg(feature = "http")]
pub use http_client::{HttpAuth, HttpClient, HttpExchange, HttpMethod, HttpRequest, HttpResponse};
pub use infrastructure::{Infrastructure, InfrastructureEndpoint, MetadataService};
pub use security::{ClientIdentity, TransportSecurity, TrustAnchors};
pub use timeout::NonZeroTimeout;
