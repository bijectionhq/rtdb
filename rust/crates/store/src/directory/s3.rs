//! [`ConditionalStore`] on S3's conditional writes: `If-None-Match: *` and `If-Match: <etag>` on `PutObject`, and
//! strongly consistent `GetObject` and `ListObjectsV2` (SPEC r4 §3.1, assumption `A-obj-cas`).
//!
//! A `412 Precondition Failed` is the CAS's conflict. A `409 ConditionalRequestConflict` (a concurrent conditional
//! write on the same key) is a conflict too: the caller re-reads. `503 SlowDown` is `Overloaded`: the caller queues
//! and retries through admission, never treats it as a failure of the operation (§9 Q8). Any other failure after the
//! request was sent leaves the outcome unknown ([`crate::directory::OUTCOME_UNKNOWN`]).

use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result};

use crate::directory::store::{ConditionalStore, Expect, Put, ReadVersion, Tag, check_key};

pub struct S3Store {
    client: Client,
    bucket: String,
    /// Prepended to every key, e.g. `cell-a/`; empty for a bucket of its own.
    root: String,
}

impl S3Store {
    pub fn new(client: Client, bucket: impl Into<String>, root: impl Into<String>) -> Self {
        Self { client, bucket: bucket.into(), root: root.into() }
    }

    pub fn from_sdk_config(config: &aws_types::SdkConfig, bucket: impl Into<String>, root: impl Into<String>) -> Self {
        Self::new(Client::new(config), bucket, root)
    }

    fn path(&self, key: &str) -> String { format!("{}{key}", self.root) }
}

fn status<E>(error: &SdkError<E>) -> Option<u16> {
    error.raw_response().map(|response| response.status().as_u16())
}

fn failed<E: ProvideErrorMetadata + std::fmt::Debug>(what: &str, error: SdkError<E>, sent: bool) -> Anomaly {
    let code = error.as_service_error().and_then(|error| error.code()).map(str::to_owned);
    if status(&error) == Some(503) || code.as_deref() == Some("SlowDown") {
        return Anomaly::overloaded_with(OverloadCause::WakesInFlight, format!("S3 asked to slow down on {what}"));
    }
    if sent && matches!(error, SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_)) {
        return crate::directory::outcome_unknown(format!("{what}: {error:?}"));
    }
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/s3", format!("{what}: {error:?}"))
}

#[async_trait]
impl ConditionalStore for S3Store {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Tag)>> {
        Ok(match self.get_version(key, None).await? {
            ReadVersion::Missing => None,
            ReadVersion::Changed(bytes, tag) => Some((bytes, tag)),
            ReadVersion::Unchanged => unreachable!("an unconditional read cannot be unchanged"),
        })
    }

    async fn get_version(&self, key: &str, known: Option<&Tag>) -> Result<ReadVersion> {
        check_key(key)?;
        let mut request = self.client.get_object().bucket(&self.bucket).key(self.path(key));
        if let Some(tag) = known { request = request.if_none_match(&tag.0); }
        let reply = match request.send().await {
            Ok(reply) => reply,
            Err(error) if status(&error) == Some(304) => return Ok(ReadVersion::Unchanged),
            Err(error) if status(&error) == Some(404) => return Ok(ReadVersion::Missing),
            Err(error) if status(&error) == Some(403) => {
                // Prefix-scoped ListBucket can make a missing GetObject answer 403.
                let listed = self.list(key, None, 1).await;
                if listed.is_ok_and(|keys| keys.first().is_none_or(|found| found != key)) {
                    return Ok(ReadVersion::Missing);
                }
                return Err(failed("GetObject", error, false));
            }
            Err(error) => return Err(failed("GetObject", error, false)),
        };
        let tag = reply.e_tag().map(|tag| Tag(tag.to_owned()))
            .ok_or_else(|| Anomaly::fault("rtdb.directory/s3", "S3 returned a register with no ETag"))?;
        let bytes = reply.body.collect().await
            .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/s3", error.to_string()))?
            .into_bytes()
            .to_vec();
        Ok(ReadVersion::Changed(bytes, tag))
    }

    async fn put(&self, key: &str, bytes: Vec<u8>, expect: Expect) -> Result<Put> {
        check_key(key)?;
        let request = self.client.put_object().bucket(&self.bucket).key(self.path(key)).body(ByteStream::from(bytes));
        let request = match expect {
            Expect::Absent => request.if_none_match("*"),
            Expect::Tag(tag) => request.if_match(tag.0),
        };
        match request.send().await {
            Ok(reply) => reply.e_tag().map(|tag| Put::Applied(Tag(tag.to_owned())))
                .ok_or_else(|| Anomaly::fault("rtdb.directory/s3", "S3 applied a conditional put and returned no ETag")),
            Err(error) if matches!(status(&error), Some(412 | 409)) => Ok(Put::Conflict),
            Err(error) => Err(failed("PutObject", error, true)),
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        check_key(key)?;
        self.client.delete_object().bucket(&self.bucket).key(self.path(key)).send().await
            .map(|_| ())
            .map_err(|error| failed("DeleteObject", error, false))
    }

    async fn delete_version(&self, key: &str, tag: &Tag) -> Result<bool> {
        check_key(key)?;
        match self.client.delete_object().bucket(&self.bucket).key(self.path(key)).if_match(&tag.0).send().await {
            Ok(_) => Ok(true),
            Err(error) if status(&error) == Some(404) => Ok(true),
            Err(error) if matches!(status(&error), Some(409 | 412)) => Ok(false),
            Err(error) => Err(failed("DeleteObject", error, true)),
        }
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        while keys.len() < limit {
            let max = i32::try_from(limit - keys.len()).unwrap_or(1_000).min(1_000);
            let mut request = self.client.list_objects_v2().bucket(&self.bucket).prefix(self.path(prefix)).max_keys(max);
            request = match (&token, after) {
                (Some(token), _) => request.continuation_token(token),
                (None, Some(after)) => request.start_after(self.path(after)),
                (None, None) => request,
            };
            let reply = request.send().await.map_err(|error| failed("ListObjectsV2", error, false))?;
            for object in reply.contents() {
                if let Some(key) = object.key().and_then(|key| key.strip_prefix(&self.root)) {
                    keys.push(key.to_owned());
                }
            }
            match reply.next_continuation_token() {
                Some(next) if reply.is_truncated().unwrap_or(false) => token = Some(next.to_owned()),
                _ => break,
            }
        }
        keys.truncate(limit);
        Ok(keys)
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn scoped_s3_reads_distinguish_missing_registers_from_denied_access() {
        const KEY: &str = "route/c/v2/1c/orders";
        const DENIED: &str = "<Error><Code>AccessDenied</Code></Error>";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(format!("http://{}", listener.local_addr().unwrap()))
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "secret", None, None, "test"))
            .force_path_style(true)
            .build();
        let store = S3Store::new(Client::from_conf(config), "cell", "root/");
        let server = tokio::spawn(async move {
            for listing in [Some(format!("root/{KEY}-other")), Some(format!("root/{KEY}")), None] {
                for list in [false, true] {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    let mut request = line.split_whitespace();
                    assert_eq!(request.next(), Some("GET"));
                    let target = request.next().unwrap();
                    let (path, query) = target.split_once('?').unwrap_or((target, ""));
                    if list {
                        assert_eq!(path.trim_end_matches('/'), "/cell");
                        assert!(query.split('&').any(|part| part == "prefix=root%2Froute%2Fc%2Fv2%2F1c%2Forders"));
                        assert!(query.split('&').any(|part| part == "max-keys=1"));
                    } else {
                        assert_eq!(path, format!("/cell/root/{KEY}"));
                    }
                    while line != "\r\n" {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                    }
                    let (status, body) = match (list, &listing) {
                        (true, Some(key)) => ("200 OK", format!("<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>{key}</Key></Contents></ListBucketResult>")),
                        _ => ("403 Forbidden", DENIED.to_owned()),
                    };
                    let reply = format!("HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
                }
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            assert!(matches!(store.get_version(KEY, None).await.unwrap(), ReadVersion::Missing));
            assert!(store.get_version(KEY, None).await.is_err());
            assert!(store.get_version(KEY, None).await.is_err());
            server.await.unwrap();
        }).await.unwrap();
    }
}
