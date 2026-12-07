use std::{collections::BTreeSet, num::NonZeroU64, time::Duration};

use http::Method;
use object_store::{
    ClientOptions,
    client::{HttpClient, HttpConnector, HttpRequest, HttpRequestBody, HttpResponse},
    path::Path,
};
use rtdb_blob::{key::ObjectKey, error::Error, error::Result};
use rtdb_store::{DeleteOutcome};
use rtdb_unit_store::remote::ExactAllocationDeletion;
use serde::Deserialize;
use url::Url;

use crate::credential::CredentialBridge;

pub(crate) struct AllocationRetirement {
    objects: Url,
    http: HttpClient,
}

impl AllocationRetirement {
    pub(crate) fn new(bucket: &str, credentials: &CredentialBridge) -> object_store::Result<Self> {
        let mut objects = Url::parse("https://storage.googleapis.com/storage/v1/b")
            .expect("GCS JSON API endpoint");
        objects
            .path_segments_mut()
            .expect("GCS JSON API path")
            .push(bucket)
            .push("o");
        let http =
            credentials.connect(&ClientOptions::default().with_timeout(Duration::from_secs(30)))?;
        Ok(Self { objects, http })
    }

    async fn request(&self, path: &Path, method: Method, url: &Url) -> Result<HttpResponse> {
        let mut request = HttpRequest::new(HttpRequestBody::empty());
        *request.uri_mut() = url.as_str().parse().map_err(|error| remote(path, error))?;
        *request.method_mut() = method;
        self.http
            .execute(request)
            .await
            .map_err(|error| remote(path, error))
    }

    async fn inventory(&self, path: &Path, mode: Inventory) -> Result<BTreeSet<NonZeroU64>> {
        let mut token: Option<String> = None;
        let mut seen = BTreeSet::new();
        let mut generations = BTreeSet::new();
        loop {
            let mut url = self.objects.clone();
            {
                let mut query = url.query_pairs_mut();
                query
                    .append_pair("prefix", path.as_ref())
                    .append_pair("fields", "items(name,generation),nextPageToken")
                    .append_pair("maxResults", "128")
                    .append_pair(mode.parameter(), "true");
                if let Some(token) = &token {
                    query.append_pair("pageToken", token);
                }
            }
            let response = self.request(path, Method::GET, &url).await?;
            if response.status().as_u16() != 200 {
                return Err(remote(
                    path,
                    format_args!("object inventory returned HTTP {}", response.status()),
                ));
            }
            let body = response
                .into_body()
                .bytes()
                .await
                .map_err(|error| remote(path, error))?;
            let page: InventoryPage =
                serde_json::from_slice(&body).map_err(|error| remote(path, error))?;
            for version in page
                .items
                .into_iter()
                .filter(|item| item.name == path.as_ref())
            {
                let generation = version
                    .generation
                    .parse()
                    .map_err(|error| remote(path, error))?;
                generations.insert(generation);
            }
            let Some(next) = page.next_page_token else {
                return Ok(generations);
            };
            if next.is_empty() || !seen.insert(next.clone()) {
                return Err(remote(
                    path,
                    "object inventory returned an invalid continuation token",
                ));
            }
            token = Some(next);
        }
    }

    async fn delete(&self, path: &Path, generation: NonZeroU64) -> Result<()> {
        let mut url = self.objects.clone();
        url.path_segments_mut()
            .expect("GCS JSON API path")
            .push(path.as_ref());
        let generation = generation.to_string();
        url.query_pairs_mut()
            .append_pair("generation", &generation)
            .append_pair("ifGenerationMatch", &generation);
        let response = self.request(path, Method::DELETE, &url).await?;
        if matches!(response.status().as_u16(), 204 | 404) {
            return Ok(());
        }
        Err(remote(
            path,
            format_args!("exact object deletion returned HTTP {}", response.status()),
        ))
    }

    async fn settle(&self, path: &Path) -> Result<DeleteOutcome> {
        let generations = self.inventory(path, Inventory::Versions).await?;
        for &generation in &generations {
            self.delete(path, generation).await?;
        }
        if !generations.is_empty() && !self.inventory(path, Inventory::Versions).await?.is_empty() {
            return Err(remote(
                path,
                "an object generation still appears in the live or versioned inventory",
            ));
        }
        if !self
            .inventory(path, Inventory::SoftDeleted)
            .await?
            .is_empty()
        {
            return Err(remote(
                path,
                "the object still has a soft-deleted generation",
            ));
        }
        Ok(if generations.is_empty() {
            DeleteOutcome::Absent
        } else {
            DeleteOutcome::Deleted
        })
    }
}

#[async_trait::async_trait]
impl ExactAllocationDeletion for AllocationRetirement {
    async fn erase(&self, _key: &ObjectKey, path: &Path) -> Result<DeleteOutcome> {
        self.settle(path).await
    }
}

#[derive(Clone, Copy)]
enum Inventory {
    Versions,
    SoftDeleted,
}

impl Inventory {
    fn parameter(self) -> &'static str {
        match self {
            Self::Versions => "versions",
            Self::SoftDeleted => "softDeleted",
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InventoryPage {
    #[serde(default)]
    items: Vec<ObjectVersion>,
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct ObjectVersion {
    name: String,
    generation: String,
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
        collections::{BTreeMap, VecDeque},
        sync::{Arc, Mutex},
    };

    use object_store::client::{HttpError, HttpService};

    use super::*;

    #[derive(Debug)]
    struct Scripted(Arc<Mutex<VecDeque<ExpectedRequest>>>);

    #[derive(Debug)]
    enum ExpectedRequest {
        List {
            mode: &'static str,
            token: Option<&'static str>,
            status: u16,
            body: &'static str,
        },
        Delete {
            generation: &'static str,
            status: u16,
        },
    }

    #[async_trait::async_trait]
    impl HttpService for Scripted {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let url = Url::parse(&request.uri().to_string()).unwrap();
            let query = url.query_pairs().collect::<BTreeMap<_, _>>();
            let expected = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected GCS request");
            let (status, body) = match expected {
                ExpectedRequest::List {
                    mode,
                    token,
                    status,
                    body,
                } => {
                    assert_eq!(request.method(), Method::GET);
                    assert_eq!(url.path(), "/storage/v1/b/bucket/o");
                    assert_eq!(query["prefix"], "storage/granted%25name");
                    assert_eq!(query[mode], "true");
                    let other = if mode == "versions" {
                        "softDeleted"
                    } else {
                        "versions"
                    };
                    assert!(!query.contains_key(other));
                    assert_eq!(query.get("pageToken").map(|value| value.as_ref()), token);
                    (status, body)
                }
                ExpectedRequest::Delete { generation, status } => {
                    assert_eq!(request.method(), Method::DELETE);
                    assert_eq!(
                        url.path(),
                        "/storage/v1/b/bucket/o/storage%2Fgranted%2525name"
                    );
                    assert_eq!(query["generation"], generation);
                    assert_eq!(query["ifGenerationMatch"], generation);
                    assert_eq!(query.len(), 2);
                    (status, "")
                }
            };
            let mut response = HttpResponse::new(body.as_bytes().to_vec().into());
            *response.status_mut() = status.try_into().unwrap();
            Ok(response)
        }
    }

    fn provider(
        exchanges: impl IntoIterator<Item = ExpectedRequest>,
    ) -> (AllocationRetirement, Arc<Mutex<VecDeque<ExpectedRequest>>>) {
        let pending = Arc::new(Mutex::new(exchanges.into_iter().collect()));
        let provider = AllocationRetirement {
            objects: Url::parse("https://storage.googleapis.com/storage/v1/b/bucket/o").unwrap(),
            http: HttpClient::new(Scripted(Arc::clone(&pending))),
        };
        (provider, pending)
    }

    fn inventory(
        mode: &'static str,
        token: Option<&'static str>,
        body: &'static str,
    ) -> ExpectedRequest {
        ExpectedRequest::List {
            mode,
            token,
            status: 200,
            body,
        }
    }

    #[tokio::test]
    async fn allocation_retirement_deletes_only_generations_of_the_exact_granted_name() {
        let path = Path::parse("storage/granted%25name").unwrap();
        let (provider, pending) = provider([
            inventory(
                "versions",
                None,
                r#"{"items":[{"name":"storage/granted%25name","generation":"2"}],"nextPageToken":"next"}"#,
            ),
            inventory(
                "versions",
                Some("next"),
                r#"{"items":[{"name":"storage/granted%25name","generation":"4"},{"name":"storage/granted%25name-extra","generation":"5"}]}"#,
            ),
            ExpectedRequest::Delete {
                generation: "2",
                status: 204,
            },
            ExpectedRequest::Delete {
                generation: "4",
                status: 404,
            },
            inventory("versions", None, "{}"),
            inventory("softDeleted", None, "{}"),
        ]);
        assert_eq!(provider.settle(&path).await.unwrap(), DeleteOutcome::Deleted);
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn allocation_retirement_refuses_retained_or_unobservable_soft_deletions() {
        let path = Path::parse("storage/granted%25name").unwrap();
        for request in [
            inventory(
                "softDeleted",
                None,
                r#"{"items":[{"name":"storage/granted%25name","generation":"2"}]}"#,
            ),
            ExpectedRequest::List {
                mode: "softDeleted",
                token: None,
                status: 400,
                body: r#"{"error":{"code":400,"errors":[{"reason":"invalidArgument"}]}}"#,
            },
        ] {
            let (provider, pending) = provider([inventory("versions", None, "{}"), request]);
            assert!(provider.settle(&path).await.is_err());
            assert!(pending.lock().unwrap().is_empty());
        }
    }
}
