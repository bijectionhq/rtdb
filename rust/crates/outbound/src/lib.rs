//! Outbound HTTP policy, verified TLS, bounded timeouts and the rustls HTTP client.
//!
//! [`External`] checks the configured [`EgressPolicy`] for third-party destinations.
//! [`Infrastructure`] grants exact configured HTTP origins and can mint a typed instance metadata destination.
//! Connections use the injected network port and a [`NonZeroTimeout`].
//! With the feature `grpc`, `grpc::GrpcOrigin` opens the channels of gRPC over the same port and the same TLS.
//!
//! The crate knows no engine, Cell, control or server type, so a client in another repository can depend on it alone.
//! `README.adoc` says what such a client supplies.
#![forbid(unsafe_code)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod connection_pool;
#[cfg(feature = "aws")]
mod aws;
pub mod binding;
pub mod connector;
pub mod egress;
#[cfg(feature = "grpc")]
pub mod grpc;
pub mod http_client;
mod http_stream;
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
pub use egress::{Destination, DestinationScheme, EgressPolicy, HostRule};
pub use http_client::{HttpAuth, HttpClient, HttpExchange, HttpMethod, HttpRequest, HttpResponse};
pub use http_stream::HttpStream;
pub use infrastructure::{Infrastructure, InfrastructureEndpoint, MetadataService};
pub use security::{ClientIdentity, TransportSecurity, TrustAnchors};
pub use timeout::NonZeroTimeout;
