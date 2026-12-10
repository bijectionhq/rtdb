//! Outbound network policy, verified TLS, bounded timeouts, rustls HTTP client, and the shared
//! OAuth `TokenSource` Monitor (Pass F §1.7, §2, §3.4, M22, I10-07, I10-13, I10-15, I10-16,
//! I10-37, I10-39).
//!
//! [`External`] checks the configured [`EgressPolicy`] for source and third-party destinations.
//! [`Infrastructure`] grants exact configured HTTP origins and can mint a typed instance metadata destination.
//! Connections use the injected network port and a [`NonZeroTimeout`].

mod connection_pool;
mod aws;
pub mod connector;
pub mod egress;
pub mod http_client;
mod http_stream;
pub mod infrastructure;
pub mod oauth;
pub mod security;
pub mod timeout;
pub mod errors;

pub use connector::External;
pub use aws::AwsHttpClient;
pub use egress::{Destination, DestinationScheme, EgressPolicy, HostRule};
pub use http_client::{HttpAuth, HttpClient, HttpExchange, HttpMethod, HttpRequest, HttpResponse};
pub use http_stream::HttpStream;
pub use infrastructure::{Infrastructure, InfrastructureEndpoint, MetadataDestination, MetadataService};
pub use oauth::{OAuthClientConfig, OAuthToken, TokenSource};
pub use security::{ClientIdentity, TransportSecurity, TrustAnchors};
pub use timeout::NonZeroTimeout;
