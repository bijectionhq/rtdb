use std::{collections::BTreeSet, time::Duration};

use futures::TryStreamExt;
use object_store::{
    ClientOptions,
    azure::{AzureAuthorizer, AzureCredentialProvider},
    client::{
        HttpClient, HttpConnector, HttpRequest, HttpRequestBody, HttpResponse, ReqwestConnector,
    },
    path::Path,
};
use rtdb_blob::{key::ObjectKey, error::Error, error::Result};
use rtdb_store::{DeleteOutcome};
use rtdb_unit_store::remote::ExactAllocationDeletion;
use serde::Deserialize;
use url::Url;

pub(crate) struct BlobStorage {
    account: String,
    container: Url,
    credentials: AzureCredentialProvider,
    http: HttpClient,
}

impl BlobStorage {
    pub(crate) fn new(
        account: String,
        container: Url,
        credentials: AzureCredentialProvider,
    ) -> object_store::Result<Self> {
        let http = ReqwestConnector::default().connect(
            &ClientOptions::default()
                .with_allow_http(container.scheme() == "http")
                .with_timeout(Duration::from_secs(30)),
        )?;
        Ok(Self {
            account,
            container,
            credentials,
            http,
        })
    }

    pub(crate) async fn request(&self, path: &Path, mut request: HttpRequest) -> Result<HttpResponse> {
        let credential = self
            .credentials
            .get_credential()
            .await
            .map_err(|error| remote(path, error))?;
        AzureAuthorizer::new(credential.as_ref(), &self.account).authorize(&mut request);
        self.http
            .execute(request)
            .await
            .map_err(|error| remote(path, error))
    }

    pub(crate) fn blob_url(&self, path: &Path) -> Result<Url> {
        let mut url = self.container.clone();
        url.path_segments_mut()
            .map_err(|_| remote(path, "blob endpoint has no path"))?
            .extend(path.parts());
        Ok(url)
    }

    async fn inventory(&self, path: &Path) -> Result<BTreeSet<Target>> {
        let mut marker = String::new();
        let mut seen = BTreeSet::new();
        let mut targets = BTreeSet::new();
        loop {
            let mut url = self.container.clone();
            url.query_pairs_mut()
                .append_pair("restype", "container")
                .append_pair("comp", "list")
                .append_pair("include", "snapshots,versions,deleted,deletedwithversions")
                .append_pair("prefix", path.as_ref())
                .append_pair("maxresults", "128")
                .append_pair("marker", &marker);
            let mut request = HttpRequest::new(HttpRequestBody::empty());
            *request.uri_mut() = url.as_str().parse().map_err(|error| remote(path, error))?;
            let response = self.request(path, request).await?;
            if response.status().as_u16() != 200 {
                return Err(remote(
                    path,
                    format_args!("blob inventory returned HTTP {}", response.status()),
                ));
            }
            let mut stream = response.into_body().bytes_stream();
            let mut xml = Vec::new();
            while let Some(chunk) = stream
                .try_next()
                .await
                .map_err(|error| remote(path, error))?
            {
                if xml.len().saturating_add(chunk.len()) > 2 * 1024 * 1024 {
                    return Err(remote(path, "blob inventory exceeded its response limit"));
                }
                xml.extend_from_slice(&chunk);
            }
            let page: InventoryPage =
                quick_xml::de::from_reader(xml.as_slice()).map_err(|error| remote(path, error))?;
            for blob in page.blobs.entries {
                if blob.name.matches(path)?
                    && let Some(target) = blob.target(path)?
                {
                    targets.insert(target);
                }
            }
            marker = page.next_marker;
            if marker.is_empty() {
                return Ok(targets);
            }
            if !seen.insert(marker.clone()) {
                return Err(remote(
                    path,
                    "blob inventory repeated a continuation marker",
                ));
            }
        }
    }

    async fn delete(&self, path: &Path, target: &Target) -> Result<()> {
        let mut url = self.blob_url(path)?;
        let mut request = HttpRequest::new(HttpRequestBody::empty());
        *request.method_mut() = "DELETE".parse().map_err(|error| remote(path, error))?;
        match target {
            Target::Snapshot { id, soft_deleted } => {
                target_version(&mut url, "snapshot", id, *soft_deleted)
            }
            Target::Version { id, soft_deleted } => {
                target_version(&mut url, "versionid", id, *soft_deleted)
            }
            Target::Current { etag } => {
                request.headers_mut().insert(
                    "if-match",
                    etag.parse().map_err(|error| remote(path, error))?,
                );
            }
        }
        *request.uri_mut() = url.as_str().parse().map_err(|error| remote(path, error))?;
        let response = self.request(path, request).await?;
        if matches!(response.status().as_u16(), 202 | 404) {
            return Ok(());
        }
        Err(remote(
            path,
            format_args!("exact blob deletion returned HTTP {}", response.status()),
        ))
    }

    async fn settle(&self, path: &Path) -> Result<DeleteOutcome> {
        let mut attempted = BTreeSet::new();
        loop {
            let targets = self.inventory(path).await?;
            if targets.is_empty() {
                return Ok(if attempted.is_empty() {
                    DeleteOutcome::Absent
                } else {
                    DeleteOutcome::Deleted
                });
            }
            for target in targets {
                if attempted.contains(&target) {
                    return Err(remote(
                        path,
                        "the inventory still contains an attempted blob deletion",
                    ));
                }
                self.delete(path, &target).await?;
                attempted.insert(target);
            }
        }
    }
}

fn target_version(url: &mut Url, selector: &str, id: &str, soft_deleted: bool) {
    let mut query = url.query_pairs_mut();
    query.append_pair(selector, id);
    if soft_deleted {
        query.append_pair("deletetype", "permanent");
    }
}

#[async_trait::async_trait]
impl ExactAllocationDeletion for BlobStorage {
    async fn erase(&self, _key: &ObjectKey, path: &Path) -> Result<DeleteOutcome> {
        self.settle(path).await
    }
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Target {
    Snapshot { id: String, soft_deleted: bool },
    Version { id: String, soft_deleted: bool },
    Current { etag: String },
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InventoryPage {
    blobs: BlobList,
    next_marker: String,
}

#[derive(Deserialize)]
struct BlobList {
    #[serde(rename = "Blob", default)]
    entries: Vec<Blob>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Blob {
    name: BlobName,
    snapshot: Option<String>,
    version_id: Option<String>,
    #[serde(default)]
    is_current_version: bool,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    has_versions_only: bool,
    properties: Option<BlobProperties>,
}

#[derive(Deserialize)]
struct BlobName {
    #[serde(rename = "@Encoded", default)]
    encoded: bool,
    #[serde(rename = "$text")]
    value: String,
}

impl BlobName {
    fn matches(&self, path: &Path) -> Result<bool> {
        if self.encoded {
            let decoded = Path::from_url_path(&self.value).map_err(|error| remote(path, error))?;
            Ok(&decoded == path)
        } else {
            Ok(self.value == path.as_ref())
        }
    }
}

#[derive(Deserialize)]
struct BlobProperties {
    #[serde(rename = "Etag")]
    etag: Option<String>,
}

impl Blob {
    fn target(self, path: &Path) -> Result<Option<Target>> {
        let soft_deleted = self.deleted;
        match (self.snapshot, self.version_id) {
            (Some(id), None) if !id.is_empty() => {
                return Ok(Some(Target::Snapshot { id, soft_deleted }));
            }
            (None, Some(id)) if !id.is_empty() => {
                if !self.is_current_version || soft_deleted {
                    return Ok(Some(Target::Version { id, soft_deleted }));
                }
            }
            (None, None) if self.has_versions_only && !soft_deleted => return Ok(None),
            (None, None) => {}
            _ => {
                return Err(remote(
                    path,
                    "blob inventory has an invalid immutable selector",
                ));
            }
        }
        if soft_deleted {
            return Err(remote(
                path,
                "a soft-deleted blob has no permanent deletion selector",
            ));
        }
        let etag = self
            .properties
            .and_then(|properties| properties.etag)
            .filter(|etag| !etag.trim().is_empty() && !etag.contains(['*', ',']))
            .ok_or_else(|| remote(path, "the live blob has no conditional deletion identity"))?;
        Ok(Some(Target::Current { etag }))
    }
}

fn remote(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Remote {
        key: path.to_string(),
        message: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use object_store::{
        StaticCredentialProvider,
        azure::AzureCredential,
        client::{HttpError, HttpService},
    };

    use super::*;

    #[derive(Debug)]
    struct Scripted(Arc<Mutex<VecDeque<ExpectedExchange>>>);

    #[derive(Debug)]
    struct ExpectedExchange {
        method: &'static str,
        path: &'static str,
        query: &'static [(&'static str, &'static str)],
        etag: Option<&'static str>,
        status: u16,
        body: String,
    }

    #[async_trait::async_trait]
    impl HttpService for Scripted {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let expected = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected Azure request");
            assert_eq!(request.method().as_str(), expected.method);
            let url = Url::parse(&request.uri().to_string()).unwrap();
            assert_eq!(url.path(), expected.path);
            let query = url
                .query_pairs()
                .collect::<std::collections::BTreeMap<_, _>>();
            if expected.method == "GET" && expected.path == "/container" {
                assert_eq!(query["prefix"], "storage/granted%25name");
                assert_eq!(
                    query["include"],
                    "snapshots,versions,deleted,deletedwithversions"
                );
            }
            for (name, value) in expected.query {
                assert_eq!(query.get(*name).map(|value| value.as_ref()), Some(*value));
            }
            if expected.method == "DELETE" {
                assert_eq!(query.len(), expected.query.len());
            }
            let condition = if expected.etag == Some("*") { "if-none-match" } else { "if-match" };
            assert_eq!(
                request
                    .headers()
                    .get(condition)
                    .map(|value| value.to_str().unwrap()),
                expected.etag
            );
            assert_eq!(request.headers()["authorization"], "Bearer az-test");
            let mut response = HttpResponse::new(expected.body.into_bytes().into());
            *response.status_mut() = expected.status.try_into().unwrap();
            Ok(response)
        }
    }

    fn inventory(marker: &'static str, blobs: &str, next: &str) -> ExpectedExchange {
        let query = match marker {
            "" => &[("marker", "")][..],
            "next" => &[("marker", "next")][..],
            _ => panic!("unexpected fixture marker"),
        };
        ExpectedExchange {
            method: "GET",
            path: "/container",
            query,
            etag: None,
            status: 200,
            body: format!(
                "<EnumerationResults><Blobs>{blobs}</Blobs><NextMarker>{next}</NextMarker></EnumerationResults>"
            ),
        }
    }

    fn deletion(
        query: &'static [(&'static str, &'static str)],
        etag: Option<&'static str>,
    ) -> ExpectedExchange {
        ExpectedExchange {
            method: "DELETE",
            path: "/container/storage/granted%2525name",
            query,
            etag,
            status: 202,
            body: String::new(),
        }
    }

    fn provider(
        exchanges: impl IntoIterator<Item = ExpectedExchange>,
    ) -> (BlobStorage, Arc<Mutex<VecDeque<ExpectedExchange>>>) {
        let pending = Arc::new(Mutex::new(exchanges.into_iter().collect()));
        let provider = BlobStorage {
            account: "account".into(),
            container: Url::parse("https://account.blob.core.windows.net/container").unwrap(),
            credentials: Arc::new(StaticCredentialProvider::new(AzureCredential::BearerToken(
                "az-test".into(),
            ))),
            http: HttpClient::new(Scripted(Arc::clone(&pending))),
        };
        (provider, pending)
    }

    #[tokio::test]
    async fn azure_cancellation_preserves_a_blob_that_commits_before_the_conditional_delete() {
        use rtdb_store::fork_upload::UploadFence;
        use rtdb_unit_store::remote::ForkUploads;
        use uuid::Uuid;

        let attempt = Uuid::from_u128(123);
        let guard = crate::fork_upload::block_id(attempt, 0);
        let block = format!("<Block><Name>{guard}</Name><Size>1</Size></Block>");
        let blocks = |committed: &str, uncommitted: &str| ExpectedExchange {
            method: "GET",
            path: "/container/storage/granted%2525name",
            query: &[("comp", "blocklist"), ("blocklisttype", "all")],
            etag: None,
            status: 200,
            body: format!("<BlockList><CommittedBlocks>{committed}</CommittedBlocks><UncommittedBlocks>{uncommitted}</UncommittedBlocks></BlockList>"),
        };
        let (provider, pending) = provider([
            blocks("", &block),
            ExpectedExchange { status: 412, ..deletion(&[], Some("*")) },
            blocks(&block, ""),
        ]);
        let path = Path::parse("storage/granted%25name").unwrap();
        provider.cancel(&path, &UploadFence::AzureAttaching(attempt)).await.unwrap();
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn allocation_retirement_checks_all_pages_and_versions_at_the_exact_blob_name() {
        let path = Path::parse("storage/granted%25name").unwrap();
        let sibling = "<Blob><Name>storage/granted%25name-extra</Name></Blob>";
        let snapshot = "<Blob><Name>storage/granted%25name</Name><Snapshot>snap</Snapshot><Deleted>true</Deleted></Blob>";
        let previous =
            "<Blob><Name>storage/granted%25name</Name><VersionId>older</VersionId></Blob>";
        let current = "<Blob><Name>storage/granted%25name</Name><VersionId>live</VersionId><IsCurrentVersion>true</IsCurrentVersion><Properties><Etag>0x123</Etag></Properties></Blob>";
        let promoted =
            "<Blob><Name>storage/granted%25name</Name><VersionId>live</VersionId></Blob>";
        let soft = "<Blob><Name>storage/granted%25name</Name><VersionId>live</VersionId><Deleted>true</Deleted></Blob>";
        let (provider, pending) = provider([
            inventory("", sibling, "next"),
            inventory("next", &format!("{snapshot}{previous}{current}"), ""),
            deletion(&[("snapshot", "snap"), ("deletetype", "permanent")], None),
            deletion(&[("versionid", "older")], None),
            deletion(&[], Some("0x123")),
            inventory("", promoted, ""),
            deletion(&[("versionid", "live")], None),
            inventory("", soft, ""),
            deletion(&[("versionid", "live"), ("deletetype", "permanent")], None),
            inventory("", sibling, ""),
        ]);
        assert_eq!(provider.settle(&path).await.unwrap(), DeleteOutcome::Deleted);
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn allocation_retirement_a_404_leaves_a_soft_deleted_version_unsettled() {
        let path = Path::parse("storage/granted%25name").unwrap();
        let soft = "<Blob><Name>storage/granted%25name</Name><VersionId>version</VersionId><Deleted>true</Deleted></Blob>";
        let mut delete = deletion(
            &[("versionid", "version"), ("deletetype", "permanent")],
            None,
        );
        delete.status = 404;
        let (provider, pending) =
            provider([inventory("", soft, ""), delete, inventory("", soft, "")]);
        assert!(provider.settle(&path).await.is_err());
        assert!(pending.lock().unwrap().is_empty());
    }
}
