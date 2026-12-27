use super::*;

/// The header of a `404` for a blob that is not there.
const MISSING: &str = "x-ms-error-code: BlobNotFound\r\n";

#[tokio::test]
async fn azure_http_adapter_exercises_the_blob_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        let probe = respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
        assert!(probe.starts_with("get /cont?restype=container "));
        for method in ["get", "head", "get"] {
            let request = respond(&listener, "404 Not Found", MISSING, "").await;
            assert!(request.starts_with(&format!("{method} /cont/contract/missing ")));
        }
        for (input, status) in [("hello world", "201 Created"), ("dup", "412 Precondition Failed")] {
            let request = fixture_request(&listener).await;
            assert!(request.request.starts_with("put /cont/contract/alpha "));
            assert_eq!(request.header("if-none-match"), Some("*"));
            assert_eq!(request.body, input.as_bytes());
            request.reply(status, "etag: \"e1\"\r\n", "").await;
        }
        for (method, status, range, body) in [
            ("get", "200 OK", None, "hello world"),
            ("get", "206 Partial Content", Some("bytes=6-10"), "world"),
            ("head", "200 OK", None, "hello world"),
            ("get", "200 OK", None, "hello world"),
        ] {
            let request = fixture_request(&listener).await;
            assert!(request.request.starts_with(&format!("{method} /cont/contract/alpha ")));
            assert_eq!(request.header("x-ms-range"), range);
            let headers = if range.is_some() { "etag: \"e1\"\r\nContent-Range: bytes 6-10/11\r\n" } else { "etag: \"e1\"\r\n" };
            request.reply(status, headers, body).await;
        }
        for (input, status) in [("updated", "201 Created"), ("stale", "412 Precondition Failed")] {
            let request = fixture_request(&listener).await;
            assert!(request.request.starts_with("put /cont/contract/alpha "));
            assert_eq!(request.header("if-match"), Some("\"e1\""));
            assert_eq!(request.body, input.as_bytes());
            request.reply(status, "etag: \"e2\"\r\n", "").await;
        }

        let mut staged_op = String::new();
        for (data, status) in [("aborted", "400 Bad Request"), ("staged-ok", "201 Created")] {
            let block = fixture_request(&listener).await;
            let id = block.block_id();
            assert_eq!(block.body, data.as_bytes());
            block.reply("201 Created", "", "").await;
            if data == "aborted" {
                let invisible = respond(&listener, "404 Not Found", MISSING, "").await;
                assert!(invisible.starts_with("get /cont/contract/beta "));
                let list = respond(&listener, "200 OK", "", &uncommitted_xml(&id)).await;
                assert!(list.starts_with("get /cont/contract/beta?comp=blocklist&blocklisttype=uncommitted "));
                let delete = respond(&listener, "202 Accepted", "", "").await;
                assert!(delete.starts_with("delete /cont/contract/beta "));
                assert!(delete.contains("if-none-match: *"));
                let verify = respond(&listener, "404 Not Found", MISSING, "").await;
                assert!(verify.starts_with("get /cont/contract/beta?comp=blocklist&blocklisttype=uncommitted "));
                // First abort checks completed() -> head 404 => AbortOutcome::Unconfirmed
                let miss_after_first_abort = respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
                assert!(miss_after_first_abort.starts_with("head /cont/contract/beta "));
                // Second abort -> uncommitted absent + head 404 => AbortOutcome::Unconfirmed
                let list2 = respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
                assert!(list2.starts_with("get /cont/contract/beta?comp=blocklist&blocklisttype=uncommitted "));
                let miss_after_abort = respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
                assert!(miss_after_abort.starts_with("head /cont/contract/beta "));
            }
            let complete = fixture_request(&listener).await;
            assert!(complete.request.starts_with("put /cont/contract/beta?comp=blocklist "));
            assert_eq!(complete.header("if-none-match"), Some("*"));
            assert!(std::str::from_utf8(&complete.body).unwrap().contains(&format!("<Uncommitted>{id}</Uncommitted>")));
            let op_hex = complete.header(AZURE_UPLOAD_OP_HEADER).expect("azure upload op header").to_owned();
            complete.reply(status, "etag: \"e3\"\r\n", "").await;
            if data == "aborted" {
                // InvalidBlockList settles via head 404 => Remote error.
                let miss_after_complete = respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
                assert!(miss_after_complete.starts_with("head /cont/contract/beta "));
            } else {
                staged_op = op_hex;
            }
        }

        let version = format!("etag: \"e3\"\r\nx-ms-version-id: v3\r\n{AZURE_UPLOAD_OP_HEADER}: {staged_op}\r\n");
        let version = version.as_str();
        // completed(&staged)
        let head = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(head.starts_with("head /cont/contract/beta "));
        let read = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(read.starts_with("get /cont/contract/beta "));
        // completed(&aborted) -> fast-rejects on mismatched x-ms-meta-rtdb_upload_op (HEAD only)
        let head_aborted = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(head_aborted.starts_with("head /cont/contract/beta "));
        // abort(&staged) -> uncommitted absent + verified completed(&staged)
        let list_after = respond(&listener, "200 OK", "", "<BlockList><UncommittedBlocks/></BlockList>").await;
        assert!(list_after.starts_with("get /cont/contract/beta?comp=blocklist&blocklisttype=uncommitted "));
        let head_after_cancel = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(head_after_cancel.starts_with("head /cont/contract/beta "));
        let read_after_cancel = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(read_after_cancel.starts_with("get /cont/contract/beta "));

        for (name, etag, size, next) in [("alpha", "e2", 7, "next"), ("beta", "e3", 9, "")] {
            let xml = format!("<EnumerationResults><Blobs><Blob><Name>contract/{name}</Name><Properties><Etag>\"{etag}\"</Etag><Content-Length>{size}</Content-Length></Properties></Blob></Blobs><NextMarker>{next}</NextMarker></EnumerationResults>");
            let list = respond(&listener, "200 OK", "", &xml).await;
            assert!(list.contains("maxresults=1&prefix=contract%2f"));
            assert_eq!(list.contains("&marker=next "), name == "beta");
        }
        for (tag, status) in [
            ("e1", "412 Precondition Failed"),
            ("e2", "202 Accepted"),
            ("e2", "404 Not Found"),
        ] {
            let delete = fixture_request(&listener).await;
            assert!(delete.request.starts_with("delete /cont/contract/alpha "));
            assert_eq!(delete.header("if-match"), Some(format!("\"{tag}\"").as_str()));
            delete.reply(status, if status.starts_with("404") { MISSING } else { "" }, "").await;
            if tag == "e1" {
                let read = respond(&listener, "200 OK", "etag: \"e2\"\r\n", "updated").await;
                assert!(read.starts_with("get /cont/contract/alpha "));
            }
        }
        respond(&listener, "404 Not Found", MISSING, "").await;

        for (known, status, body) in [("\"e3\"", "304 Not Modified", ""), ("\"e2\"", "200 OK", "staged-ok")] {
            let read = fixture_request(&listener).await;
            assert!(read.request.starts_with("get /cont/contract/beta "));
            assert_eq!(read.header("if-none-match"), Some(known));
            read.reply(status, version, body).await;
        }
        let children = respond(&listener, "200 OK", "", concat!(
            "<EnumerationResults ContainerName=\"cont\"><Prefix>contract/</Prefix><Delimiter>/</Delimiter>",
            "<Blobs><Blob><Name>contract/beta</Name></Blob><BlobPrefix><Name>contract/nested/</Name></BlobPrefix></Blobs>",
            "<NextMarker/></EnumerationResults>",
        )).await;
        assert!(children.contains("prefix=contract%2f&delimiter=%2f&maxresults=5"));
        let empty = respond(&listener, "200 OK", version, "staged-ok").await;
        assert!(empty.starts_with("head /cont/contract/beta "));
        let short = respond(&listener, "206 Partial Content", &format!("{version}Content-Range: bytes 0-1/9\r\n"), "x").await;
        assert!(short.contains("x-ms-range: bytes=0-1"));
        let hold = fixture_request(&listener).await;
        assert!(hold.request.starts_with("put /cont/contract/beta?comp=immutabilitypolicy&versionid=v3 "));
        assert_eq!(hold.header("x-ms-immutability-policy-mode"), Some("locked"));
        hold.reply("200 OK", "", "").await;
    };
    let exercise = async {
        let (store, profile) = fixture_store(&endpoint).await;
        let Holds::Retention(holds) = profile.holds else { panic!("immutability was not probed"); };
        rtdb_blob::contract::exercise(store.as_ref(), "contract").await;
        let ctx = ReadContext::foreground();
        let key = ObjectKey::new("contract/beta").unwrap();
        assert!(matches!(store.get_if_changed(&key, &Tag("\"e3\"".into()), &ctx).await.unwrap(), TaggedObject::Unchanged));
        assert!(matches!(store.get_if_changed(&key, &Tag("\"e2\"".into()), &ctx).await.unwrap(),
            TaggedObject::Changed(bytes, Tag(tag)) if bytes == b"staged-ok"[..] && tag == "\"e3\""));
        let page = store.list_children(&ObjectKey::new("contract").unwrap(),
            ChildRequest { limit: NonZeroUsize::new(5).unwrap(), cursor: None }, &ctx).await.unwrap();
        assert_eq!(page.keys, [key.clone()]);
        assert_eq!(page.child_prefixes, ["nested"]);
        assert!(matches!(page.tail, ChildTail::End));
        let (body, version) = store.observe_read(&key, Some(9..9)).await.unwrap();
        assert!(body.is_empty());
        let version = version.unwrap();
        let inverted = Range { start: 5, end: 4 };
        assert!(matches!(store.observe_read(&key, Some(inverted)).await, Err(Error::InvalidRange { .. })));
        assert!(matches!(store.observe_read(&key, Some(0..2)).await, Err(Error::InvalidRange { .. })));
        let mut foreign = version.clone();
        foreign.namespace.bucket = "different".into();
        assert!(holds.place_hold(&key, &foreign, Timestamp(1_900_000_000_000_000)).await.is_err());
        holds.place_hold(&key, &version, Timestamp(1_900_000_000_000_000)).await.unwrap();
        store.io.close_and_wait().await;
        assert!(matches!(store.create(&key, Bytes::new()).await, Err(Error::Closed(_))));
        assert!(matches!(store.list_versions(None, None, 1).await, Err(Error::Closed(_))));
        assert!(matches!(store.erase(&key).await, Err(Error::Closed(_))));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_abort_does_not_acknowledge_blocks_left_after_a_conditional_delete() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        let block = fixture_request(&listener).await;
        let id = block.block_id();
        block.reply("201 Created", "", "").await;
        let xml = uncommitted_xml(&id);
        respond(&listener, "200 OK", "", &xml).await;
        let delete = respond(&listener, "412 Precondition Failed", "", "").await;
        assert!(delete.starts_with("delete "));
        respond(&listener, "200 OK", "", &xml).await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("block").unwrap();
        let token = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"data"))).await.unwrap();
        assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

fn uncommitted_xml(id: &str) -> String {
    format!("<BlockList><UncommittedBlocks><Block><Name>{id}</Name><Size>4</Size></Block></UncommittedBlocks></BlockList>")
}

#[tokio::test]
async fn admitted_missing_reads_are_classified_under_the_callers_lease() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let tick = Arc::new(AtomicI64::new(0));
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        for index in 0..4 {
            let request = fixture_request(&listener).await;
            tick.store(index * 2 + 1, Ordering::SeqCst);
            request.reply("404 Not Found", MISSING, "").await;
        }
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("missing").unwrap();
        let clock = Arc::new({
            let tick = tick.clone();
            move || tick.load(Ordering::SeqCst)
        });
        for index in 0..4 {
            tick.store(index * 2, Ordering::SeqCst);
            let lease = Arc::new(rtdb_blob::ReadLease::new(index * 2 + 1, clock.clone()));
            let ctx = ReadContext::foreground().with_lease(Some(lease));
            let error = match index {
                0 => store.get_tagged(&key, &ctx).await.unwrap_err(),
                1 => store.read(&key, Some(0..1), &ctx).await.unwrap_err(),
                2 => store.head(&key, &ctx).await.unwrap_err(),
                _ => store.list_page(Some(&key), None, 1, &ctx).await.unwrap_err(),
            };
            assert!(matches!(error, Error::ReadLeaseExpired { .. }));
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

async fn fixture_store(endpoint: &str) -> (Arc<AzureBlobStore>, ProviderProfile) {
    let mut cfg = AzureConfig::new("acct", "cont");
    let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let origin = rtdb_outbound::InfrastructureEndpoint::new(endpoint, None).unwrap();
    let grant = Infrastructure::new(network, vec![origin], None).unwrap();
    let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(16 << 20));
    cfg.storage_account_endpoint = Some(endpoint.to_owned());
    open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic()), system_ports()).await.unwrap()
}

#[test]
fn block_ids_require_canonical_base64_and_etags_refuse_wildcards() {
    assert!(valid_block_id("YQ=="));
    for malformed in ["", "YR==", "YQ", "YQ== ", "</Uncommitted>"] {
        assert!(!valid_block_id(malformed));
    }
    let key = ObjectKey::new("blob").unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("etag", "*".parse().unwrap());
    assert!(require_etag(&key, &headers).is_err());
}

#[test]
fn shared_key_signature_includes_duplicate_metadata_values_in_order() {
    let mut headers = HeaderMap::new();
    headers.append("x-ms-meta-key", "second".parse().unwrap());
    headers.append("x-ms-meta-key", "first".parse().unwrap());
    headers.insert("x-ms-version", AZURE_API_VERSION.parse().unwrap());
    let url = Url::parse("https://acct.blob.core.windows.net/cont/blob").unwrap();
    let expected = ["GET", "", "", "", "", "", "", "", "", "", "", "",
        "x-ms-meta-key:second,first", "x-ms-version:2023-11-03", "/acct/cont/blob"].join("\n");
    let signature = base64::engine::general_purpose::STANDARD.encode(HmacSha256::new(b"key").sign(expected.as_bytes()));
    assert_eq!(sign_shared_key("acct", "a2V5", "GET", &url, 0, &headers).unwrap(), format!("SharedKey acct:{signature}"));
}

/// A `503` leaves a conditional write unknown. Controls: `412` and `429` refuse it, and a read answered `503` is busy.
#[tokio::test]
async fn azure_a_server_error_leaves_a_conditional_write_unknown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        for status in ["503 Server Busy", "412 Precondition Failed", "429 Too Many Requests"] {
            for method in ["put ", "put ", "delete "] {
                let request = respond(&listener, status, "", "").await;
                assert!(request.starts_with(method), "{request}");
            }
        }
        respond(&listener, "503 Server Busy", "", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let (key, tag) = (ObjectKey::new("key").unwrap(), Tag("\"held\"".into()));
        let body = || Bytes::from_static(b"next");
        assert!(matches!(store.create(&key, body()).await, Err(Error::Remote { .. })));
        assert!(matches!(store.replace(&key, &tag, body()).await, Err(Error::Remote { .. })));
        assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Remote { .. })));
        assert_eq!(store.create(&key, body()).await.unwrap(), CreateOutcome::Occupied);
        assert_eq!(store.replace(&key, &tag, body()).await.unwrap(), ReplaceOutcome::Conflict);
        assert_eq!(store.delete_tagged(&key, &tag).await.unwrap(), DeleteOutcome::Conflict);
        assert!(matches!(store.create(&key, body()).await, Err(Error::IoLaneFull)));
        assert!(matches!(store.replace(&key, &tag, body()).await, Err(Error::IoLaneFull)));
        assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::IoLaneFull)));
        assert!(matches!(store.read(&key, None, &ReadContext::foreground()).await, Err(Error::IoLaneFull)));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_retirement_never_deletes_a_replacement_after_listing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        for body in [
            "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>",
            "<EnumerationResults><Blobs><Blob><Name>key-neighbor</Name></Blob></Blobs><NextMarker/></EnumerationResults>",
            "<EnumerationResults><Blobs><Blob><Name>key</Name><Properties><Etag>&quot;old&quot;</Etag><ImmutabilityPolicyUntilDate>2030-01-01T00:00:00Z</ImmutabilityPolicyUntilDate></Properties></Blob></Blobs><NextMarker/></EnumerationResults>",
        ] {
            let request = respond(&listener, "200 OK", "", body).await;
            assert!(request.starts_with("get /cont?restype=container&comp=list&include=versions&prefix=key "), "{request}");
        }
        let delete = fixture_request(&listener).await;
        assert!(delete.request.starts_with("delete /cont/key "));
        assert_eq!(delete.header("if-match"), Some("\"old\""));
        delete.reply("412 Precondition Failed", "", "").await;
        let held = concat!(
            "<EnumerationResults><Blobs><Blob><Name>key</Name><VersionId>held</VersionId><Properties>",
            "<ImmutabilityPolicyUntilDate>2030-01-01T00:00:00Z</ImmutabilityPolicyUntilDate>",
            "</Properties></Blob></Blobs><NextMarker/></EnumerationResults>",
        );
        respond(&listener, "200 OK", "", held).await;
        let delete = respond(&listener, "409 Conflict", "", "").await;
        assert!(delete.starts_with("delete /cont/key?versionid=held "));
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("key").unwrap();
        assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
        assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Held { until: Timestamp(1_893_456_000_000_000) });
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn reads_require_the_requested_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "x-ms-versioning-enabled: true\r\n", "").await;
        for _ in 0..3 {
            respond(&listener, "206 Partial Content", "etag: \"e3\"\r\nContent-Range: bytes 0-1/4\r\n", "ab").await;
        }
        respond(&listener, "200 OK", "etag: \"e3\"\r\n", "ab").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("key").unwrap();
        let ctx = ReadContext::foreground();
        let shifted = store.read(&key, Some(2..4), &ctx).await;
        let whole = store.read(&key, None, &ctx).await;
        let tagged = store.get_tagged(&key, &ctx).await;
        let ignored = store.read(&key, Some(2..4), &ctx).await;
        assert!(matches!(shifted, Err(Error::Remote { .. })), "{shifted:?}");
        assert!(matches!(whole, Err(Error::Remote { .. })), "{whole:?}");
        assert!(matches!(tagged, Err(Error::Remote { .. })), "{tagged:?}");
        assert!(matches!(ignored, Err(Error::Remote { .. })), "{ignored:?}");
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_partial_enumerations_cannot_establish_absence() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "x-ms-versioning-enabled: true\r\n", "").await;
        for _ in 0..3 {
            respond(&listener, "206 Partial Content", "", "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>").await;
        }
        respond(&listener, "206 Partial Content", "", "<BlockList><UncommittedBlocks/></BlockList>").await;
        respond(&listener, "200 OK", "", "<BlockList/><BlockList/>").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("key").unwrap();
        let children = ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert!(matches!(store.list_versions(None, None, 1).await, Err(Error::Remote { .. })));
        assert!(matches!(store.list_children(&key, children, &ReadContext::foreground()).await, Err(Error::Remote { .. })));
        let url = store.blob_url(&key).unwrap();
        for _ in 0..2 {
            assert!(matches!(store.uncommitted_blocks(&key, &url).await, Err(Error::Remote { .. })));
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_retirement_checks_the_entire_version_page_before_delete() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let invalid = [
        "<EnumerationResults><Blobs><Blob><Name>key</Name><VersionId>v1</VersionId></Blob><Blob><Name>key</Name><Properties><Etag>old</Etag></Properties></Blob></Blobs><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Blobs><Blob><Name>key</Name><VersionId/></Blob></Blobs><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Blobs><Blob><Name>other</Name></Blob></Blobs><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Blobs><BlobPrefix><Name>key/</Name></BlobPrefix></Blobs><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Blobs/></EnumerationResults>",
        "<EnumerationResults><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Prefix>other</Prefix><Blobs/><NextMarker/></EnumerationResults>",
        "<EnumerationResults ContainerName=\"other\"><Blobs/><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Marker>skipped</Marker><Blobs/><NextMarker/></EnumerationResults>",
        "<EnumerationResults><MaxResults>0</MaxResults><Blobs/><NextMarker/></EnumerationResults>",
        "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults><Other/>",
        r#"<EnumerationResults><Blobs><Blob><Name Encoded="true">key</Name><VersionId>v1</VersionId></Blob></Blobs><NextMarker/></EnumerationResults>"#,
        r#"<EnumerationResults><Prefix Encoded="true">key</Prefix><Blobs/><NextMarker/></EnumerationResults>"#,
        r#"<EnumerationResults><Blobs/><NextMarker Encoded="true"/></EnumerationResults>"#,
        "<Other><Blobs/><NextMarker/></Other>",
    ];
    let serve = async {
        respond(&listener, "200 OK", "x-ms-versioning-enabled: true\r\n", "").await;
        for body in invalid.into_iter().chain([
            "<EnumerationResults><Blobs/><NextMarker>again</NextMarker></EnumerationResults>",
            "<EnumerationResults><Blobs><Blob><Name>key</Name><VersionId>v1</VersionId></Blob></Blobs><NextMarker>again</NextMarker></EnumerationResults>",
            "<EnumerationResults><Blobs/><NextMarker>a</NextMarker></EnumerationResults>",
            "<EnumerationResults><Blobs/><NextMarker>b</NextMarker></EnumerationResults>",
            "<EnumerationResults><Blobs><Blob><Name>key</Name><VersionId>v1</VersionId></Blob></Blobs><NextMarker>a</NextMarker></EnumerationResults>",
            "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>",
        ]) {
            let request = respond(&listener, "200 OK", "", body).await;
            assert!(request.starts_with("get /cont?restype=container&comp=list&include=versions&prefix=key"), "{request}");
        }
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("key").unwrap();
        for body in invalid {
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })), "{body}");
        }
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[test]
fn azure_inventory_enforces_both_returned_and_requested_limits() {
    let key = ObjectKey::new("dir").unwrap();
    let read = |limit, declared| {
        let xml = format!(concat!(
            "<EnumerationResults><MaxResults>{}</MaxResults><Blobs>",
            "<Blob><Name>dir/key</Name><VersionId>one</VersionId></Blob>",
            "<Blob><Name>dir/key</Name><VersionId>two</VersionId></Blob>",
            "</Blobs><NextMarker/></EnumerationResults>",
        ), declared);
        let AzureListResponse::EnumerationResults(page) = quick_xml::de::from_str(&xml).unwrap();
        page.into_page(&key, "cont", Some("dir/"), None, Some(limit))
    };
    assert!(matches!(read(1, 2), Err(Error::Remote { .. })));
    assert!(matches!(read(2, 1), Err(Error::Remote { .. })));
    assert_eq!(read(2, 2).unwrap().0.len(), 2);
}

#[tokio::test]
async fn azure_discriminates_409_and_404_error_codes_on_conditional_lifecycle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        respond(&listener, "409 Conflict", "x-ms-error-code: BlobAlreadyExists\r\n", "").await;
        respond(&listener, "409 Conflict", "x-ms-error-code: BlobImmutableDueToPolicy\r\n", "").await;
        respond(&listener, "409 Conflict", "x-ms-error-code: ContainerBeingDeleted\r\n", "").await;
        respond(&listener, "409 Conflict", "x-ms-error-code: BlobImmutableDueToPolicy\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: ContainerNotFound\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: ContainerNotFound\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: ContainerNotFound\r\n", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("cond").unwrap();
        let tag = Tag("\"e1\"".into());
        let body = || Bytes::from_static(b"v");
        assert_eq!(store.create(&key, body()).await.unwrap(), CreateOutcome::Occupied);
        assert!(matches!(store.create(&key, body()).await, Err(Error::Remote { .. })));
        assert!(matches!(store.replace(&key, &tag, body()).await, Err(Error::Remote { .. })));
        assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Remote { .. })));
        assert_eq!(store.replace(&key, &tag, body()).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(matches!(store.replace(&key, &tag, body()).await, Err(Error::Remote { .. })));
        assert_eq!(store.delete_tagged(&key, &tag).await.unwrap(), DeleteOutcome::Missing);
        assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Remote { .. })));
        assert!(matches!(
            store.read(&key, None, &ReadContext::foreground()).await,
            Err(Error::Remote { .. })
        ));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_abort_outcomes_and_stage_partial_failure_cleanup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        // 1. Stage a single block, then abort when already gone (Unconfirmed),
        //    abort when 503 (Remote), and zero-byte token abort when absent (Unconfirmed).
        let block = fixture_request(&listener).await;
        let id = block.block_id();
        block.reply("201 Created", "", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        respond(&listener, "200 OK", "", &uncommitted_xml(&id)).await;
        respond(&listener, "503 Server Busy", "", "").await;
        // Zero-byte token abort checks completed() -> 404 BlobNotFound -> AbortOutcome::Unconfirmed.
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        // 2. Stage 1 block that fails with 503 -> cleanup runs and fails with 503 -> MultipartAbort.
        let failed_block = fixture_request(&listener).await;
        failed_block.reply("503 Server Busy", "", "").await;
        respond(&listener, "503 Server Busy", "", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("staged").unwrap();
        let token = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"data"))).await.unwrap();
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Unconfirmed);
        assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
        let empty = store.stage(&key, StagePayload::Bytes(Bytes::new())).await.unwrap();
        assert_eq!(store.abort(&empty).await.unwrap(), AbortOutcome::Unconfirmed);
        let err = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"fail"))).await.unwrap_err();
        assert!(matches!(err, Error::MultipartAbort { .. }), "{err:?}");
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn azure_complete_invalid_block_list_settles_by_operation_and_content() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", "").await;
        let block = fixture_request(&listener).await;
        block.reply("201 Created", "", "").await;
        // 1. InvalidBlockList + owning op & digest -> Created("e1")
        let req1 = fixture_request(&listener).await;
        let op = req1.header(AZURE_UPLOAD_OP_HEADER).expect("op header").to_owned();
        req1.reply("400 Bad Request", "x-ms-error-code: InvalidBlockList\r\n", "").await;
        let own_headers = format!("etag: \"e1\"\r\n{AZURE_UPLOAD_OP_HEADER}: {op}\r\n");
        respond(&listener, "200 OK", &own_headers, "data").await;
        respond(&listener, "200 OK", &own_headers, "data").await;
        // 2. InvalidBlockList + different op with matching bytes -> Closed
        let req2 = fixture_request(&listener).await;
        req2.reply("400 Bad Request", "x-ms-error-code: InvalidBlockList\r\n", "").await;
        let other_op = UploadOperationId::mint().as_hex();
        let other_headers = format!("etag: \"e2\"\r\n{AZURE_UPLOAD_OP_HEADER}: {other_op}\r\n");
        respond(&listener, "200 OK", &other_headers, "data").await;
        respond(&listener, "200 OK", &other_headers, "data").await;
        // 3. InvalidBlockList + rival bytes -> ConflictingObject
        let req3 = fixture_request(&listener).await;
        req3.reply("400 Bad Request", "x-ms-error-code: InvalidBlockList\r\n", "").await;
        respond(&listener, "200 OK", &other_headers, "rival-bytes").await;
        // 4. InvalidBlockList + absent blob -> Remote (unknown)
        let req4 = fixture_request(&listener).await;
        req4.reply("400 Bad Request", "x-ms-error-code: InvalidBlockList\r\n", "").await;
        respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("staged").unwrap();
        let token = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"data"))).await.unwrap();
        assert_eq!(store.complete(&token).await.unwrap(), CreateOutcome::Created(Tag("\"e1\"".into())));
        assert!(matches!(store.complete(&token).await, Err(Error::Closed(_))));
        assert!(matches!(store.complete(&token).await, Err(Error::ConflictingObject(_))));
        assert!(matches!(store.complete(&token).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

/// The connection ends after a part of the object, and no header says that more was to come.
#[tokio::test]
async fn azure_refuses_a_whole_object_whose_response_names_no_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
        for _ in 0..2 {
            let mut request = fixture_request(&listener).await;
            request.reader.get_mut().write_all(b"HTTP/1.1 200 OK\r\netag: \"e1\"\r\nConnection: close\r\n\r\nhello").await.unwrap();
        }
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("contract/alpha").unwrap();
        let ctx = ReadContext::foreground();
        assert!(matches!(store.read(&key, None, &ctx).await, Err(Error::Remote { .. })));
        assert!(matches!(store.get_tagged(&key, &ctx).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}
