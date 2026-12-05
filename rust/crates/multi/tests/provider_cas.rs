#![cfg(all(feature = "hosted", any(feature = "azure", feature = "gcs", feature = "s3")))]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::{ObjectStore as Provider, RetryConfig};
use rtdb_keys::storage::remote::RemoteStore;
use rtdb_store::{Condition, ObjectStore, PutOutcome};
use rtdb_types::store::ObjectKey;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

async fn conditional_requests(
    client: impl FnOnce(String, RetryConfig) -> Arc<dyn Provider>,
    create: (&'static str, &'static str),
    replace: (&'static str, &'static str),
    generation_header: &'static str,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let store = RemoteStore::new(client(endpoint, RetryConfig { max_retries: 0, ..Default::default() }), None);
    let server = tokio::spawn(async move {
        for (method, condition, status, etag, generation, body) in [
            ("GET", None, "404 Not Found", "first", "7", ""),
            ("PUT", Some(create), "200 OK", "first", "7", ""),
            ("PUT", Some(create), "412 Precondition Failed", "first", "7", ""),
            ("PUT", Some(create), "412 Precondition Failed", "first", "7", ""),
            ("GET", None, "200 OK", "first", "7", "old"),
            ("PUT", Some(create), "412 Precondition Failed", "first", "7", ""),
            ("GET", None, "200 OK", "first", "7", "old"),
            ("PUT", Some(replace), "200 OK", "second", "8", ""),
            ("PUT", Some(replace), "412 Precondition Failed", "second", "8", ""),
            ("GET", None, "200 OK", "second", "8", "new"),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line.split_whitespace().next(), Some(method));
            let mut conditional_headers = Vec::new();
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" { break; }
                let (header, value) = line.split_once(':').unwrap();
                let header = header.to_ascii_lowercase();
                let value = value.trim();
                if ["if-none-match", "if-match", "x-goog-if-generation-match"].contains(&header.as_str()) {
                    conditional_headers.push((header.clone(), value.to_owned()));
                }
                if header == "content-length" { length = value.parse().unwrap(); }
            }
            assert_eq!(conditional_headers, condition.into_iter().map(|(header, value)| (header.to_owned(), value.to_owned())).collect::<Vec<_>>());
            reader.read_exact(&mut vec![0; length]).await.unwrap();
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"{etag}\"\r\n{generation_header}: {generation}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            reader.get_mut().write_all(response.as_bytes()).await.unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        let key = ObjectKey::new("route/c/orders").unwrap();
        let old = Bytes::from_static(b"old");
        let new = Bytes::from_static(b"new");
        assert!(store.get_tagged(&key).await.unwrap().is_none());
        let tag = store.put_if(&key, old.clone(), Condition::Absent).await.unwrap().applied().unwrap();
        assert_eq!(store.put_if(&key, old.clone(), Condition::Absent).await.unwrap(), PutOutcome::Conflict);
        assert_eq!(store.put_if(&key, old, Condition::AbsentOrIdentical).await.unwrap(), PutOutcome::Applied(tag.clone()));
        assert_eq!(store.put_if(&key, new.clone(), Condition::AbsentOrIdentical).await.unwrap(), PutOutcome::Conflict);
        let replaced = store.put_if(&key, new.clone(), Condition::Matches(tag.clone())).await.unwrap().applied().unwrap();
        assert_eq!(store.put_if(&key, new.clone(), Condition::Matches(tag)).await.unwrap(), PutOutcome::Conflict);
        assert_eq!(store.get_tagged(&key).await.unwrap(), Some((new, replaced)));
        server.await.unwrap();
    }).await.unwrap();
    store.close_and_wait().await;
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_cas_uses_the_bucket_policy_headers() {
    use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
    conditional_requests(|endpoint, retry| Arc::new(AmazonS3Builder::new()
        .with_bucket_name("bucket").with_region("us-east-1").with_endpoint(endpoint)
        .with_allow_http(true).with_skip_signature(true).with_retry(retry)
        .with_conditional_put(S3ConditionalPut::ETagMatch).build().unwrap()),
        ("if-none-match", "*"), ("if-match", "\"first\""), "x-amz-version-id").await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_cas_uses_generation_preconditions() {
    use object_store::gcp::GoogleCloudStorageBuilder;
    conditional_requests(|endpoint, retry| Arc::new(GoogleCloudStorageBuilder::new()
        .with_bucket_name("bucket").with_base_url(&endpoint).with_skip_signature(true)
        .with_retry(retry).build().unwrap()),
        ("x-goog-if-generation-match", "0"), ("x-goog-if-generation-match", "7"), "x-goog-generation").await;
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_cas_uses_blob_etag_preconditions() {
    use object_store::azure::MicrosoftAzureBuilder;
    conditional_requests(|endpoint, retry| Arc::new(MicrosoftAzureBuilder::new()
        .with_account("account").with_container_name("bucket").with_endpoint(endpoint)
        .with_allow_http(true).with_skip_signature(true).with_retry(retry).build().unwrap()),
        ("if-none-match", "*"), ("if-match", "\"first\""), "x-ms-version-id").await;
}
