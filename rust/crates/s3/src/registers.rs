use std::sync::Arc;

use aws_sdk_s3::{Client, error::{ProvideErrorMetadata, SdkError}};
use object_store::{
    ClientOptions, RetryConfig, aws::{AmazonS3Builder, S3ConditionalPut},
    client::{HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService, ReqwestConnector},
    path::Path,
};
use rtdb_unit_store::remote::{RemoteStore, TaggedDelete};
use rtdb_store::{ObjectStore, Tag};
use {rtdb_value::error::{Anomaly, Result}, rtdb_store::error::Error};

pub async fn open(
    bucket: &str,
    prefix: &str,
    wall: Arc<dyn rtdb_effects::WallClock>,
) -> Result<Arc<dyn ObjectStore>> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let credentials = config.credentials_provider()
        .ok_or_else(|| Anomaly::incorrect("xtdb.aws/credentials", "AWS default credential provider is unavailable"))?;
    let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_http_connector(RegisterConnector)
        .with_retry(RetryConfig { max_retries: 0, ..Default::default() });
    if let Some(endpoint) = std::env::var("AWS_ENDPOINT_URL_S3").ok().or_else(|| config.endpoint_url().map(str::to_owned)) {
        builder = builder.with_allow_http(endpoint.starts_with("http://")).with_endpoint(endpoint);
    }
    let builder = super::configure_authorization(builder, super::S3Authorization::Rotating {
        provider: credentials,
        region: config.region().map(|region| region.as_ref().to_owned()),
    }, wall)?;
    let client = super::build_client(builder)?;
    let delete = Arc::new(S3TaggedDelete { client: Client::new(&config), bucket: bucket.into() });
    Ok(Arc::new(RemoteStore::new_registers(client.clone(), client, prefix.to_owned(), delete)))
}

#[derive(Debug)]
struct RegisterConnector;

impl HttpConnector for RegisterConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(RegisterHttp(ReqwestConnector::default().connect(options)?)))
    }
}

#[derive(Debug)]
struct RegisterHttp(HttpClient);

#[async_trait::async_trait]
impl HttpService for RegisterHttp {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let response = self.0.execute(request).await?;
        if response.status().as_u16() == 503 {
            return Err(HttpError::new(HttpErrorKind::Unknown, Error::IoLaneFull));
        }
        Ok(response)
    }
}

// The object_store provider supports conditional puts. S3's conditional DELETE still needs the SDK operation.
struct S3TaggedDelete {
    client: Client,
    bucket: String,
}

#[async_trait::async_trait]
impl TaggedDelete for S3TaggedDelete {
    async fn delete_tagged(&self, path: &Path, tag: &Tag) -> rtdb_store::error::Result<bool> {
        let etag = tag.entity_tag().ok_or_else(|| Error::Task("S3 conditional deletion requires an ETag".into()))?;
        let key = rtdb_unit_store::remote::decode_provider_key(path.as_ref())?;
        match self.client.delete_object().bucket(&self.bucket).key(key.as_str()).if_match(etag).send().await {
            Ok(_) => Ok(true),
            Err(error) => {
                let status = error.raw_response().map(|response| response.status().as_u16());
                match status {
                    Some(404) => Ok(true),
                    Some(409 | 412) => Ok(false),
                    Some(503) => Err(Error::IoLaneFull),
                    _ if error.as_service_error().and_then(ProvideErrorMetadata::code) == Some("SlowDown") => Err(Error::IoLaneFull),
                    _ if matches!(&error, SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_)) =>
                        Err(Error::Remote { key: key.to_string(), message: format!("{error:?}") }),
                    _ => Err(Error::PermissionDenied { key: key.to_string(), message: format!("{error:?}") }),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
    use rtdb_store::{Condition, PutOutcome};
    use rtdb_store::key::ObjectKey;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn scoped_registers_distinguish_missing_from_denied_and_keep_guarded_writes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let client = Arc::new(AmazonS3Builder::new().with_bucket_name("cell").with_region("us-east-1")
            .with_endpoint(&endpoint).with_allow_http(true).with_skip_signature(true)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_http_connector(RegisterConnector)
            .with_retry(RetryConfig { max_retries: 0, ..Default::default() }).build().unwrap());
        let sdk = aws_sdk_s3::Config::builder().behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint).force_path_style(true).region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "secret", None, None, "test")).build();
        let delete = Arc::new(S3TaggedDelete { client: Client::from_conf(sdk), bucket: "cell".into() });
        let store = RemoteStore::new_registers(client.clone(), client, "root/".into(), delete);
        let target = "/cell/root/route/c/orders";
        let server = tokio::spawn(async move {
            for (method, query, condition, status, body) in [
                ("GET", false, None, "403 Forbidden", "<Error><Code>AccessDenied</Code></Error>"),
                ("GET", true, None, "200 OK", "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"),
                ("GET", false, None, "403 Forbidden", "<Error><Code>AccessDenied</Code></Error>"),
                ("GET", true, None, "403 Forbidden", "<Error><Code>AccessDenied</Code></Error>"),
                ("PUT", false, Some("if-none-match: *"), "503 Service Unavailable", ""),
                ("PUT", false, Some("if-none-match: *"), "200 OK", ""),
                ("PUT", false, Some("if-match: \"tag\""), "412 Precondition Failed", ""),
                ("DELETE", false, Some("if-match: \"tag\""), "204 No Content", ""),
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                let mut request = line.split_whitespace();
                assert_eq!(request.next(), Some(method));
                let requested = request.next().unwrap();
                if query {
                    let (path, params) = requested.split_once('?').unwrap();
                    assert_eq!(path.trim_end_matches('/'), "/cell");
                    assert!(params.contains("max-keys=1"));
                    assert!(params.contains("prefix=root%2Froute%2Fc%2Forders"));
                } else {
                    assert_eq!(requested, target);
                }
                let mut observed = None;
                let mut length = 0;
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" { break; }
                    let (header, value) = line.split_once(':').unwrap();
                    let header = header.to_ascii_lowercase();
                    let value = value.trim();
                    if ["if-match", "if-none-match"].contains(&header.as_str()) {
                        assert!(observed.replace(format!("{header}: {value}")).is_none());
                    }
                    if header == "content-length" { length = value.parse().unwrap(); }
                }
                assert_eq!(observed.as_deref(), condition);
                reader.read_exact(&mut vec![0; length]).await.unwrap();
                let reply = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nETag: \"tag\"\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let key = ObjectKey::new("route/c/orders").unwrap();
            assert!(store.get_tagged(&key).await.unwrap().is_none());
            assert!(matches!(store.get_tagged(&key).await, Err(Error::PermissionDenied { .. })));
            assert!(matches!(store.put_if(&key, bytes::Bytes::from_static(b"first"), Condition::Absent).await, Err(Error::IoLaneFull)));
            let tag = store.put_if(&key, bytes::Bytes::from_static(b"first"), Condition::Absent).await.unwrap().applied().unwrap();
            assert_eq!(store.put_if(&key, bytes::Bytes::from_static(b"next"), Condition::Matches(tag.clone())).await.unwrap(), PutOutcome::Conflict);
            assert!(store.delete_tagged(&key, &tag).await.unwrap());
            server.await.unwrap();
        }).await.unwrap();
        store.close_and_wait().await;
    }
}
