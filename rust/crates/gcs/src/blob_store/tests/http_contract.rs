use super::*;

#[tokio::test]
async fn gcs_http_adapter_exercises_the_blob_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        let probe = respond(&listener, "200 OK", "", r#"{"location":"US","objectRetention":{"mode":"Enabled"}}"#).await;
        assert!(probe.starts_with("get /storage/v1/b/test-bucket "));
        let base = "/storage/v1/b/test-bucket/o";
        for suffix in ["/contract%2fmissing?alt=media", "/contract%2fmissing", "/contract%2fmissing?alt=media"] {
            let request = respond(&listener, "404 Not Found", "", "").await;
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

        for (session, contents, status, meta) in [
            ("aborted", "aborted", "410 Gone", ""),
            ("staged", "staged-ok", "200 OK", r#"{"generation":"3","size":"9"}"#),
        ] {
            let location = format!("Location: {endpoint}/upload/session/{session}\r\n");
            let begin = respond(&listener, "200 OK", &location, "").await;
            assert!(begin.contains("uploadtype=resumable&name=contract%2fbeta&ifgenerationmatch=0 "));
            if session == "aborted" {
                let invisible = respond(&listener, "404 Not Found", "", "").await;
                assert!(invisible.starts_with(&format!("get {base}/contract%2fbeta?alt=media ")));
                let cancel = respond(&listener, "499 Client Closed Request", "", "").await;
                assert!(cancel.starts_with("delete /upload/session/aborted "));
            }
            let complete = fixture_request(&listener).await;
            assert!(complete.head.starts_with(&format!("put /upload/session/{session} ")));
            let range = format!("bytes 0-{}/{}", contents.len() - 1, contents.len());
            assert_eq!(complete.header("content-range"), Some(range.as_str()));
            assert_eq!(complete.body, contents.as_bytes());
            complete.reply(status, "", meta).await;
        }
        let head = respond(&listener, "200 OK", "", r#"{"size":"9","generation":"3"}"#).await;
        assert!(head.starts_with(&format!("get {base}/contract%2fbeta ")));
        let read = respond(&listener, "200 OK", "x-goog-generation: 3\r\n", "staged-ok").await;
        assert!(read.starts_with(&format!("get {base}/contract%2fbeta?alt=media ")));

        let first = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","items":[{"name":"contract/alpha","size":"7","generation":"2"}],"nextPageToken":"next"}"#).await;
        assert!(first.contains("maxresults=1&prefix=contract%2f "));
        let second = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","items":[{"name":"contract/beta","size":"9","generation":"3"}]}"#).await;
        assert!(second.contains("maxresults=1&prefix=contract%2f&pagetoken=next "));
        for (tag, status) in [
            ("1", "412 Precondition Failed"),
            ("2", "204 No Content"),
            ("2", "404 Not Found"),
        ] {
            let delete = respond(&listener, status, "", "").await;
            assert!(delete.starts_with(&format!("delete {base}/contract%2falpha?ifgenerationmatch={tag} ")));
            if tag == "1" {
                let read = respond(&listener, "200 OK", "x-goog-generation: 2\r\n", "updated").await;
                assert!(read.starts_with(&format!("get {base}/contract%2falpha?alt=media ")));
            }
        }
        respond(&listener, "404 Not Found", "", "").await;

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
        assert!(token.opaque().len() < 512);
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
            request.reply("404 Not Found", "", "").await;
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
    open_probed(&cfg, http, Arc::new(StaticGcsPort), IoRegion::new()).await.unwrap()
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
async fn gcs_complete_resumable_settles_lost_reply_via_status_probe_and_keeps_open_session_unknown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let serve = async {
        respond(&listener, "200 OK", "", r#"{"location":"US"}"#).await;
        // 1. Finalize -> 503, probe bytes */* -> 200 OK (settled as Created).
        let loc1 = format!("Location: {endpoint}/upload/session/s1\r\n");
        respond(&listener, "200 OK", &loc1, "").await;
        let final1 = fixture_request(&listener).await;
        assert_eq!(final1.header("content-range"), Some("bytes 0-4/5"));
        final1.reply("503 Service Unavailable", "", "").await;
        let probe1 = fixture_request(&listener).await;
        assert_eq!(probe1.header("content-range"), Some("bytes */*"));
        probe1.reply("200 OK", "", r#"{"generation":"9","size":"5"}"#).await;

        // 2. Finalize -> 503, probe bytes */* -> 308 (still open -> stays Remote).
        let loc2 = format!("Location: {endpoint}/upload/session/s2\r\n");
        respond(&listener, "200 OK", &loc2, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe2 = fixture_request(&listener).await;
        assert_eq!(probe2.header("content-range"), Some("bytes */*"));
        probe2.reply("308 Resume Incomplete", "", "").await;

        // 3. Finalize -> 503, probe bytes */* -> 412 (settled as Occupied).
        let loc3 = format!("Location: {endpoint}/upload/session/s3\r\n");
        respond(&listener, "200 OK", &loc3, "").await;
        respond(&listener, "503 Service Unavailable", "", "").await;
        let probe3 = fixture_request(&listener).await;
        assert_eq!(probe3.header("content-range"), Some("bytes */*"));
        probe3.reply("412 Precondition Failed", "", "").await;

        // 4. Finalize on an already-ended session -> 410 Gone (definite Closed, no probe).
        let loc4 = format!("Location: {endpoint}/upload/session/s4\r\n");
        respond(&listener, "200 OK", &loc4, "").await;
        respond(&listener, "410 Gone", "", "").await;
    };
    let exercise = async {
        let (store, _) = fixture_store(&endpoint).await;
        let key = ObjectKey::new("resumable").unwrap();
        let t1 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert_eq!(store.complete(&t1).await.unwrap(), CreateOutcome::Created(Tag("9".into())));

        let t2 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(store.complete(&t2).await, Err(Error::Remote { .. })));

        let t3 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        assert_eq!(store.complete(&t3).await.unwrap(), CreateOutcome::Occupied);

        let t4 = store.stage(&key, StagePayload::Bytes(Bytes::from_static(b"hello"))).await.unwrap();
        let err = store.complete(&t4).await.unwrap_err();
        assert!(matches!(err, Error::Closed(_)) && !err.is_unknown_write(), "{err:?}");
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
        respond(&listener, "404 Not Found", "", "").await;
        respond(&listener, "404 Not Found", "", missing_bucket).await;
        let loc = format!("Location: {endpoint}/upload/session/cancel\r\n");
        respond(&listener, "200 OK", &loc, "").await;
        respond(&listener, "499 Client Closed Request", "", "").await;
        respond(&listener, "410 Gone", "", "").await;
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
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::AlreadyEnded);
        assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}
