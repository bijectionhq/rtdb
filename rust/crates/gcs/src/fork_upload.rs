use std::{num::NonZeroU64, time::Duration};

use bytes::Bytes;
use http::Method;
use object_store::{
    ClientOptions,
    client::{HttpClient, HttpConnector, HttpRequest, HttpRequestBody, HttpResponse},
    path::Path,
};
use rtdb_blob::{error::{Error, Result}};
use rtdb_store::{fork_upload::UploadFence};
use rtdb_unit_store::remote::{ForkAttachment, ForkPayload, ForkUploads, PublicationResult};
use serde::Deserialize;
use url::Url;
use uuid::Uuid;

use crate::credential::CredentialBridge;

const CHUNK_BYTES: usize = 8 << 20;

pub(crate) struct ResumableUploads {
    objects: Url,
    http: HttpClient,
}

impl ResumableUploads {
    pub(crate) fn new(bucket: &str, credentials: &CredentialBridge) -> object_store::Result<Self> {
        Ok(Self {
            objects: objects_url(bucket),
            http: credentials.connect(&ClientOptions::default().with_timeout(Duration::from_secs(30)))?,
        })
    }

    fn session(&self, path: &Path, fence: &UploadFence) -> Result<Url> {
        let (UploadFence::GcsResumable(uri) | UploadFence::GcsAttaching(uri)) = fence else {
            return Err(remote(path, "The upload names another provider"));
        };
        self.check_session(path, uri)
    }

    fn check_session(&self, path: &Path, uri: &str) -> Result<Url> {
        let invalid = || remote(path, "GCS did not supply a valid resumable session for this object");
        let url = Url::parse(uri).map_err(|_| invalid())?;
        if url.origin() != self.objects.origin() || url.path() != self.objects.path()
            || !url.username().is_empty() || url.password().is_some() || url.fragment().is_some()
        {
            return Err(invalid());
        }
        let mut upload_id = false;
        let mut object = false;
        for (key, value) in url.query_pairs() {
            match key.as_ref() {
                "upload_id" if !value.is_empty() && !upload_id => upload_id = true,
                "name" if value == path.as_ref() && !object => object = true,
                "upload_id" | "name" => return Err(invalid()),
                _ => {}
            }
        }
        if !upload_id { return Err(invalid()); }
        Ok(url)
    }

    async fn request(
        &self, path: &Path, method: Method, url: &Url, body: Bytes, headers: &[(&str, &str)],
    ) -> Result<HttpResponse> {
        let length = body.len().to_string();
        let mut request = HttpRequest::new(HttpRequestBody::from(body));
        *request.uri_mut() = url.as_str().parse().map_err(|_| remote(path, "Invalid GCS upload request address"))?;
        *request.method_mut() = method;
        request.headers_mut().insert("content-length", length.parse().expect("numeric content length"));
        for &(name, value) in headers {
            let name = http::header::HeaderName::from_bytes(name.as_bytes()).expect("static header name");
            request.headers_mut().insert(name, value.parse().map_err(|_| remote(path, "Invalid GCS upload header"))?);
        }
        // The resumable URI carries upload authority. Transport errors may contain it.
        self.http.execute(request).await.map_err(|_| remote(path, "GCS upload exchange failed"))
    }

    async fn completed(&self, path: &Path, response: HttpResponse) -> Result<FinishedObject> {
        let bytes = response.into_body().bytes().await.map_err(|_| remote(path, "GCS completion body was unavailable"))?;
        let object: FinishedObject = serde_json::from_slice(&bytes).map_err(|_| remote(path, "GCS completion body was malformed"))?;
        if object.name != path.as_ref() || object.generation.parse::<NonZeroU64>().is_err() {
            return Err(remote(path, "GCS completion named another object or omitted its generation"));
        }
        Ok(object)
    }
}

#[async_trait::async_trait]
impl ForkUploads for ResumableUploads {
    async fn begin(&self, path: &Path, attempt: Uuid, length: u64) -> Result<UploadFence> {
        let mut url = self.objects.clone();
        url.query_pairs_mut().append_pair("uploadType", "resumable")
            .append_pair("name", path.as_ref()).append_pair("ifGenerationMatch", "0");
        let metadata = serde_json::json!({ "metadata": { "rtdb-publication": attempt.to_string() } });
        let length = length.to_string();
        let response = self.request(path, Method::POST, &url, metadata.to_string().into(), &[
            ("content-type", "application/json; charset=utf-8"),
            ("x-upload-content-type", "application/octet-stream"),
            ("x-upload-content-length", &length),
        ]).await?;
        match response.status().as_u16() {
            200 | 201 => {
                let uri = response.headers().get("location").and_then(|value| value.to_str().ok())
                    .ok_or_else(|| remote(path, "GCS did not return a resumable session"))?;
                Ok(UploadFence::GcsResumable(self.check_session(path, uri)?.to_string()))
            }
            412 => Err(Error::ConflictingObject(path.to_string())),
            status => Err(remote(path, format_args!("Starting the GCS upload returned HTTP {status}"))),
        }
    }

    async fn attach(&self, path: &Path, mut attachment: ForkAttachment<'_>, mut payload: ForkPayload) -> Result<PublicationResult> {
        let url = self.session(path, attachment.fence())?;
        let length = payload.length();
        let mut offset = 0u64;
        loop {
            let bytes = payload.read_chunk(CHUNK_BYTES).await.map_err(|error| remote(path, error))?;
            let next = offset + bytes.len() as u64;
            if next == length { attachment.arm().await.map_err(|error| remote(path, error))?; }
            let response = if length <= CHUNK_BYTES as u64 {
                self.request(path, Method::PUT, &url, bytes, &[("content-type", "application/octet-stream")]).await?
            } else {
                let range = format!("bytes {offset}-{}/{length}", next - 1);
                self.request(path, Method::PUT, &url, bytes, &[
                    ("content-type", "application/octet-stream"), ("content-range", &range),
                ]).await?
            };
            match response.status().as_u16() {
                200 | 201 if next == length => {
                    let object = self.completed(path, response).await?;
                    if object.size.parse::<u64>().ok() != Some(length) {
                        return Err(remote(path, "The GCS object size differs from the admitted write"));
                    }
                    return Ok(PublicationResult::Published { version: Some(object.generation), etag: None });
                }
                308 if next < length && accepted_through(&response) == next.checked_sub(1) => offset = next,
                412 => return Ok(PublicationResult::Conflict),
                status => return Err(remote(path, format_args!("GCS did not establish upload progress at HTTP {status}"))),
            }
        }
    }

    async fn cancel(&self, path: &Path, fence: &UploadFence) -> Result<()> {
        let url = self.session(path, fence)?;
        let response = self.request(path, Method::DELETE, &url, Bytes::new(), &[]).await?;
        match response.status().as_u16() {
            499 | 404 | 410 => Ok(()),
            400 | 409 | 412 => {
                let status = self.request(path, Method::PUT, &url, Bytes::new(), &[("content-range", "bytes */*")]).await?;
                match status.status().as_u16() {
                    200 | 201 => self.completed(path, status).await.map(drop),
                    404 | 410 => Ok(()),
                    value => Err(remote(path, format_args!("GCS did not confirm the end of the session at HTTP {value}"))),
                }
            }
            status => Err(remote(path, format_args!("Cancelling the GCS session returned HTTP {status}"))),
        }
    }
}

fn objects_url(bucket: &str) -> Url {
    let mut objects = Url::parse("https://storage.googleapis.com/upload/storage/v1/b").expect("GCS JSON upload endpoint");
    objects.path_segments_mut().expect("GCS API path").push(bucket).push("o");
    objects
}

fn accepted_through(response: &HttpResponse) -> Option<u64> {
    response.headers().get("range")?.to_str().ok()?.strip_prefix("bytes=0-")?.parse().ok()
}

#[derive(Deserialize)]
struct FinishedObject {
    name: String,
    generation: String,
    size: String,
}

fn remote(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Remote { key: path.to_string(), message: message.to_string() }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::{Arc, Mutex}};

    use object_store::{client::{HttpError, HttpService}, memory::InMemory};
    use rtdb_store::{
        ObjectStore as _,
        directory::{Db, RegisterObjects, registers::fork_staging::{ForkStaging, ForkStagingPhase}},
        key::ObjectKey,
    };
    use rtdb_unit_store::remote::RemoteStore;

    use super::*;

    const SESSION: &str = "https://storage.googleapis.com/upload/storage/v1/b/bucket/o?name=staged&upload_id=opaque";
    const COMPLETE: &str = r#"{"name":"staged","size":"4","generation":"17"}"#;

    #[derive(Debug)]
    struct Scripted(Arc<Mutex<VecDeque<Expected>>>);

    #[derive(Debug)]
    enum Expected {
        Begin,
        Final,
        Delete(u16),
        Status { code: u16, body: &'static str },
    }

    #[async_trait::async_trait]
    impl HttpService for Scripted {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let expectation = self.0.lock().unwrap().pop_front().expect("unexpected GCS request");
            let response = match expectation {
                Expected::Begin => {
                    assert_eq!(request.method(), Method::POST);
                    let url = Url::parse(&request.uri().to_string()).unwrap();
                    let query: std::collections::BTreeMap<_, _> = url.query_pairs().collect();
                    assert_eq!(query["name"], "staged");
                    assert_eq!(query["ifGenerationMatch"], "0");
                    let mut response = response(200, "");
                    response.headers_mut().insert("location", SESSION.parse().unwrap());
                    response
                }
                Expected::Final => {
                    assert_eq!(request.method(), Method::PUT);
                    assert_eq!(request.uri().to_string(), SESSION);
                    assert_eq!(request.body().as_bytes().unwrap().as_ref(), b"fork");
                    response(503, "")
                }
                Expected::Delete(code) => {
                    assert_eq!(request.method(), Method::DELETE);
                    assert_eq!(request.uri().to_string(), SESSION);
                    response(code, "")
                }
                Expected::Status { code, body } => {
                    assert_eq!(request.method(), Method::PUT);
                    assert_eq!(request.uri().to_string(), SESSION);
                    assert_eq!(request.headers()["content-range"], "bytes */*");
                    response(code, body)
                }
            };
            Ok(response)
        }
    }

    fn response(code: u16, body: &'static str) -> HttpResponse {
        let mut response = HttpResponse::new(Bytes::from_static(body.as_bytes()).into());
        *response.status_mut() = code.try_into().unwrap();
        response
    }

    fn scripted(exchanges: impl IntoIterator<Item = Expected>) -> (Arc<ResumableUploads>, Arc<Mutex<VecDeque<Expected>>>) {
        let pending = Arc::new(Mutex::new(exchanges.into_iter().collect()));
        (Arc::new(ResumableUploads { objects: objects_url("bucket"), http: HttpClient::new(Scripted(pending.clone())) }), pending)
    }

    #[tokio::test]
    async fn a_lost_gcs_completion_keeps_the_armed_session_for_recovery() {
        let (uploads, pending) = scripted([Expected::Begin, Expected::Final, Expected::Delete(409),
            Expected::Status { code: 200, body: COMPLETE }]);
        let store = RemoteStore::new(Arc::new(InMemory::new()), None).with_fork_uploads(uploads.clone());
        let registers = RegisterObjects::new(Arc::new(RemoteStore::new(Arc::new(InMemory::new()), None)));
        let stages = ForkStaging::new(&registers, "test", Db(Uuid::from_u128(1))).unwrap();
        let attempt = Uuid::from_u128(2);
        let writing = stages.start(stages.prepare(attempt, 50).await.unwrap()).await.unwrap();
        let key = ObjectKey::new("staged").unwrap();
        assert!(writing.run(store.put(&key, Bytes::from_static(b"fork"))).await.is_err());
        let row = stages.observe(attempt).await.unwrap().unwrap();
        let ForkStagingPhase::Writing { uploads: held, .. } = row.value else { panic!("missing staging row"); };
        let upload = held.values().next().unwrap();
        assert!(matches!(&upload.fence, UploadFence::GcsAttaching(_)));
        uploads.cancel(&Path::from("staged"), &upload.fence).await.unwrap();
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_live_resumable_session_cannot_settle_until_cancelled() {
        let (uploads, pending) = scripted([Expected::Delete(409), Expected::Status { code: 308, body: "" }, Expected::Delete(499)]);
        let path = Path::from("staged");
        let fence = UploadFence::GcsResumable(SESSION.into());
        assert!(uploads.cancel(&path, &fence).await.is_err());
        uploads.cancel(&path, &fence).await.unwrap();
        assert!(uploads.check_session(&Path::from("another-object"), SESSION).is_err());
        assert!(uploads.check_session(&path, &SESSION.replace("storage.googleapis.com", "elsewhere.example")).is_err());
        assert!(pending.lock().unwrap().is_empty());
    }
}
