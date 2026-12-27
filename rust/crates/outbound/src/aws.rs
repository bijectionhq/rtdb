//! Route a signed SDK request to its one explicitly granted foundation pool.
use std::{fmt, num::NonZeroUsize};

use aws_credential_types::provider::SharedCredentialsProvider;
use aws_smithy_runtime_api::client::{
    http::{HttpClient as SmithyClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector},
    orchestrator::HttpRequest,
    result::ConnectorError,
    runtime_components::RuntimeComponents,
};

use crate::{Destination, DestinationScheme, HttpClient, Infrastructure, NonZeroTimeout};

#[derive(Clone)]
pub struct AwsHttpClient {
    http: HttpClient<Infrastructure>,
    timeout: NonZeroTimeout,
    maximum_response_bytes: NonZeroUsize,
}

impl AwsHttpClient {
    pub fn new(
        http: HttpClient<Infrastructure>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Self {
        Self { http, timeout, maximum_response_bytes }
    }

    /// Share the same pinned infrastructure grant with an AWS Query API client.
    pub fn infrastructure_client(&self) -> HttpClient<Infrastructure> { self.http.clone() }

}

/// One AWS service client's bound use: its origin-scoped transport, signing region and the process's explicit
/// credential provider. The process composition issues it; no environment is read here.
#[derive(Clone)]
pub struct AwsScope {
    http: AwsHttpClient,
    region: String,
    credentials: SharedCredentialsProvider,
}

impl AwsScope {
    pub fn new(http: AwsHttpClient, region: String, credentials: SharedCredentialsProvider) -> Self {
        Self { http, region, credentials }
    }

    pub fn http(&self) -> &AwsHttpClient { &self.http }

    pub fn region(&self) -> &str { &self.region }

    pub fn credentials(&self) -> &SharedCredentialsProvider { &self.credentials }
}

impl fmt::Debug for AwsScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsScope").field("region", &self.region).finish_non_exhaustive()
    }
}

impl fmt::Debug for AwsHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsHttpClient").finish_non_exhaustive()
    }
}

impl SmithyClient for AwsHttpClient {
    fn http_connector(&self, settings: &HttpConnectorSettings, runtime: &RuntimeComponents) -> SharedHttpConnector {
        let origins = self.http.connector.endpoints.iter()
            .filter(|(origin, _)| origin.scheme() == DestinationScheme::Https)
            .map(|(origin, client)| {
                let transport = bijection_outbound::aws::AwsHttpClient {
                    client: client.clone(),
                    timeout: self.timeout.as_duration(),
                    limit: self.maximum_response_bytes.get(),
                };
                (origin.clone(), transport.http_connector(settings, runtime))
            }).collect();
        SharedHttpConnector::new(Granted(origins))
    }
}

#[derive(Debug)]
struct Granted(Vec<(Destination, SharedHttpConnector)>);

impl HttpConnector for Granted {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        if let Ok(destination) = Destination::parse_http(request.uri())
            && let Some((_, connector)) = self.0.iter().find(|(grant, _)| grant.same_origin(&destination))
        {
            return connector.call(request);
        }
        HttpConnectorFuture::new(async {
            Err(ConnectorError::user(Box::new(crate::egress::egress_denied("AWS request outside the HTTPS grant"))))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_types::body::SdkBody;

    #[tokio::test]
    async fn metadata_is_never_an_sdk_origin() {
        let request = HttpRequest::try_from(http::Request::get("http://169.254.170.2/").body(SdkBody::empty()).unwrap()).unwrap();
        assert!(Granted(Vec::new()).call(request).await.unwrap_err().is_user());
    }
}
