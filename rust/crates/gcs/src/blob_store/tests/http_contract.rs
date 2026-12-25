use rtdb_blob::{crc32c_base64, publish_staged};

use super::*;

fn initiation_op(request: &FixtureRequest) -> String {
    serde_json::from_slice::<serde_json::Value>(&request.body)
        .unwrap()["metadata"][UPLOAD_OPERATION_METADATA_KEY]
        .as_str()
        .unwrap()
        .to_owned()
}

fn object_meta_json(bucket: &str, name: &str, generation: &str, content: &[u8], op: &str) -> String {
    serde_json::json!({
        "bucket": bucket,
        "name": name,
        "generation": generation,
        "size": content.len().to_string(),
        "crc32c": crc32c_base64(content),
        "metadata": {
            UPLOAD_OPERATION_METADATA_KEY: op,
        }
    })
    .to_string()
}

/// The body of a `404` for an object that is not there.
const MISSING: &str = r#"{"error":{"code":404,"message":"Not Found"}}"#;

#[tokio::test]
async fn gcs_http_adapter_exercises_the_blob_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        let probe = respond(&listener, "200 OK", "", r#"{"location":"US","objectRetention":{"mode":"Enabled"}}"#).await;
        assert!(probe.starts_with("get /storage/v1/b/test-bucket "));
        let base = "/storage/v1/b/test-bucket/o";
        for suffix in ["/contract%2fmissing?alt=media", "/contract%2fmissing", "/contract%2fmissing?alt=media"] {
            let request = respond(&listener, "404 Not Found", "", MISSING).await;
            assert!(request.starts_with(&format!("get {base}{suffix} ")));
        }
        for (condition, input, status, meta) in [
            ("0", "hello world", "200 OK", r#"{"generation":"1"}"#),
            ("0", "dup", "412 Precondition Failed", ""),
        ] {
            let request = fixture_request(&listener).await;
            assert!(request.head.starts_with("post /upload/storage/v1/b/test-bucket/o?"));
            assert!(request.head.contains(&format!("uploadtype=media&name=contract%2falpha&ifgenerationmatch={condition} ")));
            assert_eq!(request.body, input.as_bytes());
            request.reply(status, "", meta).await;
        }
        for (status, range, body) in [("200 OK", None, "hello world"), ("206 Partial Content", Some("bytes=6-10"), "world")] {
            let request = fixture_request(&listener).await;
            assert!(request.head.starts_with(&format!("get {base}/contract%2falpha?alt=media ")));
            assert_eq!(request.header("range"), range);
            let headers = if range.is_some() { "x-goog-generation: 1\r\nContent-Range: bytes 6-10/11\r\n" } else { "x-goog-generation: 1\r\n" };
            request.reply(status, headers, body).await;
        }
        let head = respond(&listener, "200 OK", "", r#"{"size":"11","generation":"1"}"#).await;
        assert!(head.starts_with(&format!("get {base}/contract%2falpha ")));
        let tagged = respond(&listener, "200 OK", "x-goog-generation: 1\r\n", "hello world").await;
        assert!(tagged.starts_with(&format!("get {base}/contract%2falpha?alt=media ")));
        for (input, status, meta) in [
            ("updated", "200 OK", r#"{"generation":"2"}"#),
            ("stale", "412 Precondition Failed", ""),
        ] {
            let request = fixture_request(&listener).await;
            assert!(request.head.contains("uploadtype=media&name=contract%2falpha&ifgenerationmatch=1 "));
            assert_eq!(request.body, input.as_bytes());
            request.reply(status, "", meta).await;
        }

        let mut staged_op = String::new();
        for (session, contents) in [("aborted", b"aborted".as_slice()), ("staged", b"staged-ok".as_slice())] {
            let location = format!("Location: {endpoint}/upload/session/{session}\r\n");
            let begin = fixture_request(&listener).await;
            assert!(begin.head.contains("uploadtype=resumable&name=contract%2fbeta&ifgenerationmatch=0 "));
            let op = initiation_op(&begin);
            begin.reply("200 OK", &location, "").await;
            if session == "aborted" {
                let invisible = respond(&listener, "404 Not Found", "", MISSING).await;
                assert!(invisible.starts_with(&format!("get {base}/contract%2fbeta?alt=media ")));
                let cancel1 = respond(&listener, "499 Client Closed Request", "", "").await;
                assert!(cancel1.starts_with("delete /upload/session/aborted "));
                // Second abort -> 410 + head 404 => Unconfirmed
                let cancel2 = respond(&listener, "410 Gone", "", "").await;
                assert!(cancel2.starts_with("delete /upload/session/aborted "));
                let miss_after_abort = respond(&listener, "404 Not Found", "", MISSING).await;
                assert!(miss_after_abort.starts_with(&format!("get {base}/contract%2fbeta ")));
            } else {
                staged_op = op.clone();
            }
            let complete = fixture_request(&listener).await;
            assert!(complete.head.starts_with(&format!("put /upload/session/{session} ")));
            let range = format!("bytes 0-{}/{}", contents.len() - 1, contents.len());
            assert_eq!(complete.header("content-range"), Some(range.as_str()));
            assert_eq!(complete.body, contents);
            if session == "aborted" {
                complete.reply("410 Gone", "", "").await;
                // Ended session settles via head -> 404 => Remote error.
                let miss_after_complete = respond(&listener, "404 Not Found", "", MISSING).await;
                assert!(miss_after_complete.starts_with(&format!("get {base}/contract%2fbeta ")));
            } else {
                let meta = object_meta_json("test-bucket", "contract/beta", "3", contents, &op);
                complete.reply("200 OK", "", &meta).await;
            }
        }
        let staged_meta = object_meta_json("test-bucket", "contract/beta", "3", b"staged-ok", &staged_op);
        // completed(&staged)
        let head = respond(&listener, "200 OK", "", &staged_meta).await;
        assert!(head.starts_with(&format!("get {base}/contract%2fbeta ")));
        let read = respond(&listener, "200 OK", "x-goog-generation: 3\r\n", "staged-ok").await;
        assert!(read.starts_with(&format!("get {base}/contract%2fbeta?alt=media ")));
        // completed(&aborted) -> fast-rejects on mismatched operation metadata (head only)
        let head_aborted = respond(&listener, "200 OK", "", &staged_meta).await;
        assert!(head_aborted.starts_with(&format!("get {base}/contract%2fbeta ")));
        // abort(&staged) -> 200 OK on ended session + verified completed(&staged)
        let cancel_staged = respond(&listener, "200 OK", "", "").await;
        assert!(cancel_staged.starts_with("delete /upload/session/staged "));
        let head_after_cancel = respond(&listener, "200 OK", "", &staged_meta).await;
        assert!(head_after_cancel.starts_with(&format!("get {base}/contract%2fbeta ")));
        let read_after_cancel = respond(&listener, "200 OK", "x-goog-generation: 3\r\n", "staged-ok").await;
        assert!(read_after_cancel.starts_with(&format!("get {base}/contract%2fbeta?alt=media ")));

        let first = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","items":[{"name":"contract/alpha","size":"7","generation":"2"}],"nextPageToken":"next"}"#).await;
        assert!(first.contains("maxresults=1&prefix=contract%2f "));
        let second = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","items":[{"name":"contract/beta","size":"9","generation":"3"}]}"#).await;
        assert!(second.contains("maxresults=1&prefix=contract%2f&pagetoken=next "));
        for (tag, status) in [
            ("1", "412 Precondition Failed"),
            ("2", "204 No Content"),
            ("2", "404 Not Found"),
        ] {
            let delete = respond(&listener, status, "", if status.starts_with("404") { MISSING } else { "" }).await;
            assert!(delete.starts_with(&format!("delete {base}/contract%2falpha?ifgenerationmatch={tag} ")));
            if tag == "1" {
                let read = respond(&listener, "200 OK", "x-goog-generation: 2\r\n", "updated").await;
                assert!(read.starts_with(&format!("get {base}/contract%2falpha?alt=media ")));
            }
        }
        respond(&listener, "404 Not Found", "", MISSING).await;

        for (known, status, body) in [("3", "304 Not Modified", ""), ("2", "200 OK", "staged-ok")] {
            let conditional = respond(&listener, status, "x-goog-generation: 3\r\n", body).await;
            assert!(conditional.starts_with(&format!("get {base}/contract%2fbeta?alt=media&ifgenerationnotmatch={known} ")));
        }
        let children = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","items":[{"name":"contract/beta"}],"prefixes":["contract/nested/"]}"#).await;
        assert!(children.contains("prefix=contract%2f&delimiter=%2f&maxresults=5"));
        let empty = respond(&listener, "200 OK", "", r#"{"size":"9","generation":"3"}"#).await;
        assert!(empty.starts_with(&format!("get {base}/contract%2fbeta ")));
        let short = respond(&listener, "206 Partial Content", "x-goog-generation: 3\r\nContent-Range: bytes 0-1/9\r\n", "x").await;
        assert!(short.contains("range: bytes=0-1"));
        let hold = fixture_request(&listener).await;
        assert!(hold.head.starts_with(&format!("patch {base}/contract%2fbeta?generation=3 ")));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&hold.body).unwrap()["retention"]["mode"], "Locked");
        hold.reply("200 OK", "", "{}").await;
    };
    let exercise = async {
        let (store, profile) = fixture_store(&endpoint).await;
        let Holds::Retention(holds) = profile.holds else { panic!("object retention was not probed"); };
        rtdb_blob::contract::exercise(store.as_ref(), "contract").await;
        let ctx = ReadContext::foreground();
        let key = ObjectKey::new("contract/beta").unwrap();
        assert!(matches!(store.get_if_changed(&key, &Tag("3".into()), &ctx).await.unwrap(), TaggedObject::Unchanged));
        assert!(matches!(store.get_if_changed(&key, &Tag("2".into()), &ctx).await.unwrap(),
            TaggedObject::Changed(bytes, Tag(tag)) if bytes == b"staged-ok"[..] && tag == "3"));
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
async fn gcs_stages_aligned_file_chunks_and_verifies_each_provider_offset() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let size = RESUMABLE_CHUNK_BYTES + RESUMABLE_ALIGNMENT + 3;
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US","retentionPolicy":{"retentionPeriod":"3600"}}"#).await;
        let location = format!("Location: {endpoint}/upload/session/file\r\n");
        respond(&listener, "200 OK", &location, "").await;
        for (start, length) in [(0, RESUMABLE_CHUNK_BYTES), (RESUMABLE_CHUNK_BYTES, RESUMABLE_ALIGNMENT)] {
            let chunk = fixture_request(&listener).await;
            let end = start + length - 1;
            let request_range = format!("bytes {start}-{end}/*");
            assert_eq!(chunk.header("content-range"), Some(request_range.as_str()));
            assert_eq!(chunk.body, vec![7; length]);
            chunk.reply("308 Resume Incomplete", &format!("Range: bytes=0-{end}\r\n"), "").await;
        }
        let final_chunk = fixture_request(&listener).await;
        let range = format!("bytes {}-{}/{size}", size - 3, size - 1);
        assert_eq!(final_chunk.header("content-range"), Some(range.as_str()));
        assert_eq!(final_chunk.body, [7; 3]);
        let meta = format!(r#"{{"generation":"17","size":"{size}"}}"#);
        final_chunk.reply("200 OK", "", &meta).await;
    };
    let exercise = async {
        let (store, profile) = fixture_store(&endpoint).await;
        assert!(matches!(profile.holds, Holds::None { .. }));
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), vec![7; size]).await.unwrap();
        let key = ObjectKey::new("file").unwrap();
        let token = store.stage(&key, StagePayload::File(file.path().to_owned())).await.unwrap();
        assert!(token.body(STAGED_UPLOAD).unwrap().len() < 512);
        assert!(matches!(store.complete(&token).await.unwrap(), CreateOutcome::Created(Tag(tag)) if tag == "17"));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn admitted_missing_reads_are_classified_under_the_callers_lease() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let tick = Arc::new(AtomicI64::new(0));
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US"}"#).await;
        for index in 0..4 {
            let request = fixture_request(&listener).await;
            tick.store(index * 2 + 1, Ordering::SeqCst);
            request.reply("404 Not Found", "", MISSING).await;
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

async fn fixture_store(endpoint: &str) -> (Arc<GcsBlobStore>, ProviderProfile) {
    let mut cfg = GcsConfig::new("proj-1", "test-bucket");
    let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let origin = rtdb_outbound::InfrastructureEndpoint::new(endpoint, None).unwrap();
    let grant = Infrastructure::new(network, vec![origin], None).unwrap();
    let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(16 << 20));
    cfg.endpoint = Some(endpoint.to_owned());
    open_probed(&cfg, http, Arc::new(StaticGcsPort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap()
}

/// A `503` leaves a conditional write unknown. Controls: `412` and `429` refuse it, and a read answered `503` is busy.
#[tokio::test]
async fn gcs_a_server_error_leaves_a_conditional_write_unknown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US"}"#).await;
        for status in ["503 Service Unavailable", "412 Precondition Failed", "429 Too Many Requests"] {
            for method in ["post ", "post ", "delete "] {
                let request = respond(&listener, status, "", "").await;
                assert!(request.starts_with(method), "{request}");
            }
        }
        respond(&listener, "503 Service Unavailable", "", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let (key, tag) = (ObjectKey::new("key").unwrap(), Tag("7".into()));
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
async fn reads_require_the_requested_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
        for _ in 0..3 {
            respond(&listener, "206 Partial Content", "x-goog-generation: 3\r\nContent-Range: bytes 0-1/4\r\n", "ab").await;
        }
        respond(&listener, "200 OK", "x-goog-generation: 3\r\n", "ab").await;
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
async fn gcs_partial_pages_cannot_establish_absence() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
        for _ in 0..4 {
            respond(&listener, "206 Partial Content", "", r#"{"kind":"storage#objects"}"#).await;
        }
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("dir").unwrap();
        let ctx = ReadContext::foreground();
        let children = ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert!(matches!(store.list_versions(None, None, 1).await, Err(Error::Remote { .. })));
        assert!(matches!(store.list_page(None, None, 1, &ctx).await, Err(Error::Remote { .. })));
        assert!(matches!(store.list_children(&key, children, &ctx).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn gcs_erasure_checks_the_whole_listing_before_deleting_a_generation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let invalid = [
        r#"{"kind":"storage#objects","items":[["dir/key","5","7"]]}"#,
        r#"["storage#objects",[]]"#,
        r#"{"kind":"storage#objects","items":[{"name":"dir/key","generation":"5","retention":[]}]}"#,
        r#"{"kind":"storage#objects","items":[{"name":"dir/key"}]}"#,
        r#"{"kind":"storage#objects","items":[{"name":"dir/key","generation":"5"},{"name":"dir/key","generation":"0"}]}"#,
        r#"{"kind":"storage#objects","items":[{"generation":"5"}]}"#,
        r#"{"kind":"storage#objects","items":[{"name":"elsewhere","generation":"5"}]}"#,
        r#"{"kind":"storage#objects","prefixes":["dir/key/"]}"#,
        r#"{"kind":"storage#objects","nextPageToken":""}"#,
        r#"{"kind":"storage#objects","nextPageToken":null}"#,
        r#"{"kind":"storage#bucket"}"#,
        r#"{}"#,
    ];
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
        for body in invalid.into_iter().chain([
            r#"{"kind":"storage#objects","nextPageToken":"same"}"#,
            r#"{"kind":"storage#objects","items":[{"name":"dir/key","generation":"7"}],"nextPageToken":"same"}"#,
            r#"{"kind":"storage#objects","nextPageToken":"a"}"#,
            r#"{"kind":"storage#objects","nextPageToken":"b"}"#,
            r#"{"kind":"storage#objects","items":[{"name":"dir/key","generation":"7"}],"nextPageToken":"a"}"#,
            r#"{"kind":"storage#objects"}"#,
        ]) {
            let request = respond(&listener, "200 OK", "", body).await;
            assert!(request.starts_with("get /storage/v1/b/test-bucket/o?versions=true&prefix=dir%2fkey"), "{request}");
        }
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("dir/key").unwrap();
        for body in invalid {
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })), "{body}");
        }
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
        assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn gcs_complete_resumable_binds_probe_and_settles_expired_sessions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US"}"#).await;
        let base = "/storage/v1/b/test-bucket/o/resumable";

        // 1. Finalize -> 503, probe bytes */* -> 200 OK with exact size + crc32c + rtdb_upload_op (Created).
        let loc1 = format!("Location: {endpoint}/upload/session/s1\r\n");
        let begin1 = fixture_request(&listener).await;
        let op1 = initiation_op(&begin1);
        begin1.reply("200 OK", &loc1, "").await;
        let final1 = fixture_request(&listener).await;
        assert_eq!(final1.header("content-range"), Some("bytes 0-4/5"));
        final1.reply("503 Service Unavailable", "", "").await;
        let probe1 = fixture_request(&listener).await;
        assert_eq!(probe1.header("content-range"), Some("bytes */*"));
        probe1
            .reply("200 OK", "", &object_meta_json("test-bucket", "resumable", "9", b"hello", &op1))
            .await;

        // 2. Finalize -> 503, probe bytes */* -> 200 OK matching size ONLY (missing crc32c) -> refused (stays Remote).
        let loc2 = format!("Location: {endpoint}/upload/session/s2\r\n");
        let begin2 = fixture_request(&listener).await;
        let op2 = initiation_op(&begin2);
        begin2.reply("200 OK", &loc2, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe2 = fixture_request(&listener).await;
        assert_eq!(probe2.header("content-range"), Some("bytes */*"));
        probe2
            .reply(
                "200 OK",
                "",
                &serde_json::json!({
                    "generation": "10",
                    "size": "5",
                    "metadata": { UPLOAD_OPERATION_METADATA_KEY: op2 }
                })
                .to_string(),
            )
            .await;

        // 3. Finalize -> 503, probe bytes */* -> 200 OK with wrong rtdb_upload_op -> refused (stays Remote).
        let loc3 = format!("Location: {endpoint}/upload/session/s3\r\n");
        let begin3 = fixture_request(&listener).await;
        let _op3 = initiation_op(&begin3);
        begin3.reply("200 OK", &loc3, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe3 = fixture_request(&listener).await;
        assert_eq!(probe3.header("content-range"), Some("bytes */*"));
        probe3
            .reply(
                "200 OK",
                "",
                &object_meta_json("test-bucket", "resumable", "11", b"hello", &UploadOperationId::mint().as_hex()),
            )
            .await;

        // 4. Finalize -> 503, probe bytes */* -> 308 (still open -> stays Remote).
        let loc4 = format!("Location: {endpoint}/upload/session/s4\r\n");
        respond(&listener, "200 OK", &loc4, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe4 = fixture_request(&listener).await;
        assert_eq!(probe4.header("content-range"), Some("bytes */*"));
        probe4.reply("308 Resume Incomplete", "", "").await;

        // 5. Finalize -> 503, probe bytes */* -> 412 (settled as Occupied).
        let loc5 = format!("Location: {endpoint}/upload/session/s5\r\n");
        respond(&listener, "200 OK", &loc5, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe5 = fixture_request(&listener).await;
        assert_eq!(probe5.header("content-range"), Some("bytes */*"));
        probe5.reply("412 Precondition Failed", "", "").await;

        // 6. F13-P7-10 History A: expired session (410 Gone) after lost success where THIS upload
        //    created the object -> settles Created(tag) / Ok(Published), never false definitive loss.
        let loc6 = format!("Location: {endpoint}/upload/session/s6\r\n");
        let begin6 = fixture_request(&listener).await;
        let op6 = initiation_op(&begin6);
        begin6.reply("200 OK", &loc6, "").await;
        respond(&listener, "410 Gone", "", "").await;
        let head6 = respond(&listener, "200 OK", "", &object_meta_json("test-bucket", "resumable", "12", b"hello", &op6)).await;
        assert!(head6.starts_with(&format!("get {base} ")));
        let read6 = respond(&listener, "200 OK", "x-goog-generation: 12\r\n", "hello").await;
        assert!(read6.starts_with(&format!("get {base}?alt=media ")));

        // 7. F13-P7-10 History B (absent key): expired/cancelled session (410 Gone) + key absent ->
        //    stays unknown Error::Remote (never false success, never false Closed from provider code alone).
        let loc7 = format!("Location: {endpoint}/upload/session/s7\r\n");
        respond(&listener, "200 OK", &loc7, "").await;
        respond(&listener, "410 Gone", "", "").await;
        respond(&listener, "404 Not Found", "", MISSING).await;
        // publish_staged checks completed() + verify_occupied() on unknown write -> both see 404.
        respond(&listener, "404 Not Found", "", MISSING).await;
        respond(&listener, "404 Not Found", "", MISSING).await;

        // 8. F13-P7-10 History B (aborted token while sibling wrote identical bytes):
        //    410 Gone + object carries op_other != op8 -> refuses Error::Closed (no false success).
        let loc8 = format!("Location: {endpoint}/upload/session/s8\r\n");
        let begin8 = fixture_request(&listener).await;
        let _op8 = initiation_op(&begin8);
        begin8.reply("200 OK", &loc8, "").await;
        respond(&listener, "410 Gone", "", "").await;
        let other_op = UploadOperationId::mint().as_hex();
        respond(&listener, "200 OK", "", &object_meta_json("test-bucket", "resumable", "13", b"hello", &other_op)).await;
        respond(&listener, "200 OK", "x-goog-generation: 13\r\n", "hello").await;

        // 9. Ended session (404) while rival wrote different bytes -> Err(Error::ConflictingObject).
        let loc9 = format!("Location: {endpoint}/upload/session/s9\r\n");
        respond(&listener, "200 OK", &loc9, "").await;
        respond(&listener, "404 Not Found", "", "").await;
        respond(&listener, "200 OK", "", &object_meta_json("test-bucket", "resumable", "14", b"rival", &other_op)).await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("resumable").unwrap();
        let digest = sha256(b"hello");

        let t1 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert_eq!(store.complete(&t1).await.unwrap(), CreateOutcome::Created(Tag("9".into())));

        let t2 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(store.complete(&t2).await, Err(Error::Remote { .. })));

        let t3 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(store.complete(&t3).await, Err(Error::Remote { .. })));

        let t4 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(store.complete(&t4).await, Err(Error::Remote { .. })));

        let t5 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert_eq!(store.complete(&t5).await.unwrap(), CreateOutcome::Occupied);

        let t6 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        let published = publish_staged(store.as_ref(), &t6, digest, 5).await.unwrap();
        assert_eq!(published.tag, Tag("12".into()));

        let t7 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        let err7 = publish_staged(store.as_ref(), &t7, digest, 5).await.unwrap_err();
        assert!(matches!(err7, Error::Remote { .. }) && err7.is_unknown_write(), "{err7:?}");

        let t8 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        let err8 = publish_staged(store.as_ref(), &t8, digest, 5).await.unwrap_err();
        assert!(matches!(err8, Error::Closed(_)) && !err8.is_unknown_write(), "{err8:?}");

        let t9 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(store.complete(&t9).await, Err(Error::ConflictingObject(_))));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

#[tokio::test]
async fn gcs_discriminates_missing_bucket_404_and_cancel_outcomes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let missing_bucket = r#"{"error":{"code":404,"message":"The specified bucket does not exist."}}"#;
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US"}"#).await;
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        respond(&listener, "404 Not Found", "", MISSING).await;
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        let loc = format!("Location: {endpoint}/upload/session/cancel\r\n");
        let begin = fixture_request(&listener).await;
        let op = initiation_op(&begin);
        begin.reply("200 OK", &loc, "").await;
        // 1. 499 -> Revoked
        respond(&listener, "499 Client Closed Request", "", "").await;
        // 2. 410 + key absent -> Unconfirmed
        respond(&listener, "410 Gone", "", "").await;
        respond(&listener, "404 Not Found", "", MISSING).await;
        // 3. 200 OK (already finalized) + key matches exact op & content -> AlreadyEnded { completed: Some(meta) }
        respond(&listener, "200 OK", "", "").await;
        respond(&listener, "200 OK", "", &object_meta_json("test-bucket", "cond", "21", b"abc", &op)).await;
        respond(&listener, "200 OK", "x-goog-generation: 21\r\n", "abc").await;
        // 4. Ambiguous 200 OK + absent object -> AbortOutcome::Unconfirmed
        respond(&listener, "200 OK", "", "").await;
        respond(&listener, "404 Not Found", "", MISSING).await;
        // 5. Fork cancel receiving ambiguous 200 OK -> ForkCancellation::Unconfirmed
        let fork_loc = format!("Location: {endpoint}/upload/session/fork-ambiguous\r\n");
        let fork_begin = fixture_request(&listener).await;
        fork_begin.reply("200 OK", &fork_loc, "").await;
        respond(&listener, "200 OK", "", "").await;
        // 6. Fork cancel & abort receiving 404 missing-bucket -> Remote error (never Fenced / AlreadyEnded)
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        // 7. Fork cancel receiving missing session before explicit revocation
        respond(&listener, "404 Not Found", "", "No such upload").await;
        respond(&listener, "499 Client Closed Request", "", "").await;
        // 8. 503 -> Remote error
        respond(&listener, "503 Service Unavailable", "", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("cond").unwrap();
        let tag = Tag("7".into());
        assert!(matches!(store.replace(&key, &tag, Bytes::from_static(b"v")).await, Err(Error::Remote { .. })));
        assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Remote { .. })));
        assert_eq!(store.delete_tagged(&key, &tag).await.unwrap(), DeleteOutcome::Missing);
        assert!(matches!(
            store.read(&key, None, &ReadContext::foreground()).await,
            Err(Error::Remote { .. })
        ));
        let token = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"abc"))).await.unwrap();
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Unconfirmed);
        let ended = store.abort(&token).await.unwrap();
        assert_eq!(ended.completed().map(|meta| &meta.tag), Some(&Tag("21".into())));
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Unconfirmed);
        let fork_id: ForkUploadId =
            serde_json::from_str("\"00000000-0000-0000-0000-00000000002a\"").unwrap();
        let fork_token = store.allocate_fork(&key, fork_id, 3).await.unwrap();
        assert_eq!(store.cancel_fork(&fork_token).await.unwrap().open(&fork_token, ()).unwrap(), ForkCancellation::Unconfirmed);
        assert!(matches!(store.cancel_fork(&fork_token).await, Err(Error::Remote { .. })));
        assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
        assert_eq!(store.cancel_fork(&fork_token).await.unwrap().open(&fork_token, ()).unwrap(), ForkCancellation::Unconfirmed);
        assert_eq!(store.cancel_fork(&fork_token).await.unwrap().open(&fork_token, ()).unwrap(), ForkCancellation::Fenced);
        assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}

/// The connection ends after a part of the object, and no header says that more was to come.
#[tokio::test]
async fn gcs_refuses_a_whole_object_whose_response_names_no_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US","objectRetention":{"mode":"Enabled"}}"#).await;
        for _ in 0..2 {
            let mut request = fixture_request(&listener).await;
            request.reader.get_mut().write_all(b"HTTP/1.1 200 OK\r\nx-goog-generation: 1\r\nConnection: close\r\n\r\nhello").await.unwrap();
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
