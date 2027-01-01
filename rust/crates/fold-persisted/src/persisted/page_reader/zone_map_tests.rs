use super::*;

    #[test]
    fn shared_nested_buffers_count_once_and_each_view_keeps_its_headers() {
        use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StructArray};
        use arrow_schema::{DataType, Field};

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let data = values.to_data();
        let bytes = data.buffers()[0].capacity().max(data.buffers()[0].len());
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("x", DataType::Int64, false)), values,
        )]));
        let header = std::mem::size_of_val(&data);
        let batch = RecordBatch::try_from_iter([("a", Arc::clone(&nested)), ("b", nested)]).unwrap();
        assert_eq!(unique_batch_memory_size(&batch), size_of::<RecordBatch>() + 4 * header + bytes);
    }

    #[test]
    fn full_page_and_empty_put_projection_keep_distinct_cache_identities() {
        let full = PreparedProjection::new(DataProjection::Full);
        assert_eq!(full.identity, projection_fingerprint(ProjectionKind::Full, None));
        assert_ne!(full.identity, PreparedProjection::new(DataProjection::PutColumns(&[])).identity);
        let scan = ScanProjection::new(Vec::new());
        assert_ne!(PreparedProjection::narrow_scan(&scan).identity, PreparedProjection::new(DataProjection::PutColumns(&[])).identity);
        assert_ne!(scan.identity, full.identity);
    }

    #[test]
    fn page_charges_preserve_minimums_and_saturate_at_the_machine_limit() {
        use reader_step::{count_page, decoded_charge, membership_bytes, prefetch_room, wire_estimate};
        assert_eq!(wire_estimate(None), 65536);
        assert_eq!(wire_estimate(Some((9, 8))), 1);
        assert_eq!(wire_estimate(Some((8, 8))), 1);
        assert_eq!(wire_estimate(Some((8, 31))), 23);
        assert_eq!(prefetch_room(21, 12), 9);
        assert_eq!(prefetch_room(21, 22), 0);
        assert_eq!(decoded_charge(0, 5, 6), 12);
        assert_eq!(decoded_charge(usize::MAX - 2, 1, 2), usize::MAX);
        assert_eq!(membership_bytes(3), 48);
        assert_eq!(membership_bytes(usize::MAX), usize::MAX);
        assert_eq!(count_page(u64::MAX), u64::MAX);
    }

    #[test]
    fn membership_reuse_requires_the_lease_object_and_both_endpoints() {
        use reader_step::{complete_membership, membership_hit};
        let extent = (3, 19);
        assert!(membership_hit(true, true, extent, extent));
        assert!(!membership_hit(false, true, extent, extent));
        assert!(!membership_hit(true, false, extent, extent));
        assert!(!membership_hit(true, true, extent, (2, 19)));
        assert!(!membership_hit(true, true, extent, (3, 20)));
        assert!(complete_membership(0));
        assert!(!complete_membership(1));
    }

    #[test]
    fn feed_pruning_needs_a_bounded_request_and_evidence_from_every_leaf() {
        use reader_step::{feed_scratch, include_leaf, keep_feed_page, skip_feed_keys};
        let ends: &[(&[u8], &[u8])] = &[(b"", b"m"), (b"x", b""), (b"", b"")];
        assert!(skip_feed_keys(0, &[]));
        assert!(!skip_feed_keys(1, &[]));
        assert!(!skip_feed_keys(1, &ends[..2]));
        assert!(skip_feed_keys(1, ends));
        assert!(keep_feed_page(None));
        assert!(!keep_feed_page(Some(include_leaf(false, false))));
        assert!(keep_feed_page(Some(include_leaf(include_leaf(false, true), false))));
        assert_eq!(feed_scratch(2), 192);
        assert_eq!(feed_scratch(usize::MAX), usize::MAX);
    }

    #[test]
    fn a_merge_may_leave_out_a_row_behind_a_newer_one_of_its_time() {
        use rtdb_storage_encoding::time::EventHeader;
        use rtdb_value::time::Interval;
        let row = |id: u8, at: i64, op: EventOp| EventHeader {
            position: None, commit_position: 0, iid: Iid([id; 16]), system_from: Timestamp(at), valid_time: Interval::ALL, op,
        };
        let mut newer = NewerOfRow::default();
        let taken = [
            row(1, 30, EventOp::Put), row(1, 30, EventOp::Put), row(1, 20, EventOp::Put),
            row(2, 20, EventOp::Erase), row(2, 10, EventOp::Put), row(2, 5, EventOp::Put), row(3, 10, EventOp::Put),
        ].iter().map(|row| newer.may_take(row)).collect::<Vec<_>>();
        assert_eq!(taken, [false, true, false, false, true, true, false]);
    }

    #[tokio::test]
    async fn zone_map_pruning_skips_unreadable_and_out_of_window_pages_with_zero_decodes() {
        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, zone_map::{ClosedUnitsFilter, ValidTimeRange, ZoneMapFilter, derive_zone_map_salt}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_storage_encoding::zone_label::{label_bit, label_mask};
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName, key_id::KeyId};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(1);

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8], unit: &[u8]| StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![id])),
                ("label".into(), Value::Binary(label.to_vec())),
                ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
            ])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("label".into(), Value::Binary(Vec::new()).logical_type()),
            ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
        ]);

        // 4 distinct pages with distinct IID buckets, labels, valid-time windows, and erasure units.
        let page_events = [
            vec![make_ev(0x10, (100, 200), b"tenant-a", b"unit-a")],
            vec![make_ev(0x50, (300, 400), b"tenant-b", b"unit-b")],
            vec![make_ev(0x90, (500, 600), b"tenant-c", b"unit-c")],
            vec![make_ev(0xD0, (700, 800), b"tenant-d", b"unit-d")],
        ];
        let batches: Vec<_> = page_events
            .iter()
            .map(|evs| build_event_batch(evs, Some(fields.clone()), None).unwrap())
            .collect();
        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let unit_salt = [0x5A; 32];
        let zm_salt = derive_zone_map_salt(&unit_salt);

        let build_trie = |seq_base: u64, with_zone_maps: bool| {
            let storage = Arc::clone(&storage);
            let memory = Arc::clone(&memory);
            let data_bytes = data_bytes.clone();
            let batches = batches.clone();
            async move {
                let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
                let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
                meta_builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])]).unwrap();
                let (metadata, _stats) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
                let dir = if with_zone_maps {
                    PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, Some("label"), &memory).unwrap()
                } else {
                    PageDirectory::capture_bytes(&data_bytes, &memory).unwrap()
                };
                let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

                let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
                let data_name = PhysicalObjectName { sequence: seq_base, ..producer };
                let meta_name = PhysicalObjectName { sequence: seq_base + 1, ..producer };
                let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
                let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
                let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
                let stored_meta = storage.object_store().put_unit(&meta_unit, &ARROW_FILE, meta_bytes.into()).await.unwrap();

                let desc = publication::File {
                    data: Some(publication::PhysicalObject {
                        name: Some(data_name.history_name().into()),
                        sha256: Some(stored_data.sha256.to_vec()),
                        length: Some(stored_data.length),
                        version: None,
                        sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    metadata: Some(publication::PhysicalObject {
                        name: Some(meta_name.history_name().into()),
                        sha256: Some(stored_meta.sha256.to_vec()),
                        length: Some(stored_meta.length),
                        version: None,
                        sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
                    ..Default::default()
                };
                CatalogTrie::published(&desc).unwrap()
            }
        };

        let trie_v3 = build_trie(10, true).await;
        let trie_v1 = build_trie(20, false).await;

        // 1. Unreadable scope (zero intersection) skips all 4 pages with 0 decodes!
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(0),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert!(seen.is_empty());
        assert_eq!(stats.pages_considered, 4);
        assert_eq!(stats.pages_skipped, 4);
        assert_eq!(stats.pages_skipped_label, 4);
        assert_eq!(stats.pages_decoded, 0);

        // 2. Single-label scope hits only matching page(s) and decodes zero unrelated pages.
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        let scope_b = label_bit(&zm_salt, b"tenant-b");
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(scope_b),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert!(seen.contains(&Iid([0x50; 16])));
        assert_eq!(stats.pages_considered, 4);
        assert_eq!(stats.pages_skipped + stats.pages_decoded, 4);
        assert!(stats.pages_skipped_label >= 2);

        // 3. Valid-time window skips 3 out-of-window pages with exact 1 decode.
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(520, 580).unwrap()),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen, vec![Iid([0x90; 16])]);
        assert_eq!(stats.pages_skipped_valid_time, 3);
        assert_eq!(stats.pages_decoded, 1);

        // 4. Closed erasure units skip 2 erased pages before decoding.
        let closed = [KeyId::of(b"unit-a").0, KeyId::of(b"unit-d").0];
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed)),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen, vec![Iid([0x50; 16]), Iid([0x90; 16])]);
        assert_eq!(stats.pages_skipped_erased, 2);
        assert_eq!(stats.pages_decoded, 2);

        // 5. Legacy RTDBDIR1 trie without zone maps conservatively scans all 4 pages (zero false negatives).
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v1,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(0).with_valid_range(ValidTimeRange::half_open(0, 1).unwrap()),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen.len(), 4);
        assert_eq!(stats.pages_skipped, 0);
        assert_eq!(stats.pages_decoded, 4);

        {
            let keyed = KeyedTrie::open(&storage, &memory, &slug, &trie_v3).await.unwrap();
            let window = ValidTimeRange::half_open(520, 580).unwrap();
            let compiled = keyed.compile_zone_map_query(&ZoneMapQuery::unrestricted().with_valid_range(window)).unwrap();
            let mut routed = route_pages(&storage, &memory, || Ok(()), &slug, &trie_v3, |_, _| true).await.unwrap();
            let all = ZoneMapFilter::unrestricted();
            let first = std::ptr::from_ref(&routed.pages[&0]);
            assert_eq!(routed.prune_by_zone_map(&all, None), 0);
            assert_eq!(std::ptr::from_ref(&routed.pages[&0]), first);
            let mut stats = ZoneMapPruningStats::default();
            assert_eq!(routed.prune_by_zone_map(&all.with_valid_range(window), Some(&mut stats)), 3);
            assert_eq!(stats.pages_considered, 4);
            assert_eq!(stats.pages_skipped_valid_time, 3);
            assert_eq!(routed.pages.keys().copied().collect::<Vec<_>>(), [2]);
            for page in &*keyed.pages {
                let decision = keyed.evaluate_compiled_zone_map_query(page.page, &compiled);
                assert_eq!(decision.may_match(), routed.pages.contains_key(&page.page));
            }
        }

        // 6. Randomized zero-false-negative sweep over 60 queries against full scan.
        let all_labels: [&[u8]; 4] = [b"tenant-a", b"tenant-b", b"tenant-c", b"tenant-d"];
        let all_units: [[u8; 32]; 4] = [
            KeyId::of(b"unit-a").0,
            KeyId::of(b"unit-b").0,
            KeyId::of(b"unit-c").0,
            KeyId::of(b"unit-d").0,
        ];
        let mut seed: u64 = 0x1234_5678_9ABC_DEF0;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed
        };
        let mut total_skipped = 0u64;
        for _ in 0..60 {
            let q_lo = (next() % 900) as i64;
            let q_hi = q_lo + (next() % 300) as i64 + 1;
            let q_range = ValidTimeRange::half_open(q_lo, q_hi).unwrap();
            let chosen_mask_bits = next() % 16;
            let chosen_labels: Vec<&[u8]> = (0..4)
                .filter(|&i| (chosen_mask_bits >> i) & 1 != 0)
                .map(|i| all_labels[i])
                .collect();
            let c_mask = label_mask(&zm_salt, chosen_labels.iter().copied());
            let closed_bits = next() % 16;
            let closed_u: Vec<[u8; 32]> = (0..4)
                .filter(|&i| (closed_bits >> i) & 1 != 0)
                .map(|i| all_units[i])
                .collect();

            let filter = ZoneMapFilter::unrestricted()
                .with_scope_mask(c_mask)
                .with_valid_range(q_range)
                .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_u));

            let mut stats = ZoneMapPruningStats::default();
            let mut pruned_iids = BTreeSet::new();
            trie_events_in_with_zone_map(
                &storage, &memory, &cancel, &slug, &trie_v3,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                None,
                &filter,
                Some(&mut stats),
                |ev| { pruned_iids.insert(ev.iid); Ok(()) },
            ).await.unwrap();
            total_skipped += stats.pages_skipped;

            // Every ground-truth matching row MUST appear in `pruned_iids`.
            for (idx, evs) in page_events.iter().enumerate() {
                let ev = &evs[0];
                let valid_ok = (q_range.from < ev.valid_time.upper().0 && ev.valid_time.lower().0 < q_range.to);
                let label_ok = chosen_labels.contains(&all_labels[idx]);
                let unit_open = !closed_u.contains(&all_units[idx]);
                if valid_ok && label_ok && unit_open {
                    assert!(pruned_iids.contains(&ev.iid), "FALSE NEGATIVE for page {idx}");
                }
            }
        }
        assert!(total_skipped > 0);
    }

    pub(in crate::persisted) struct DelayedCountingBlobStore {
        pub(in crate::persisted) inner: Arc<dyn rtdb_blob::BlobStore>,
        pub(in crate::persisted) data_key: ObjectKey,
        pub(in crate::persisted) delay: std::time::Duration,
        pub(in crate::persisted) data_reads: Arc<std::sync::atomic::AtomicU64>,
        pub(in crate::persisted) in_flight: Arc<std::sync::atomic::AtomicUsize>,
        pub(in crate::persisted) max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
        pub(in crate::persisted) read_ranges: Arc<parking_lot::Mutex<Vec<std::ops::Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl rtdb_blob::BlobStore for DelayedCountingBlobStore {
        fn namespace(&self) -> &rtdb_blob::NamespaceId {
            self.inner.namespace()
        }

        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::object::CreateOutcome> {
            self.inner.create(key, bytes).await
        }

        async fn replace(
            &self,
            key: &ObjectKey,
            tag: &rtdb_blob::Tag,
            bytes: Bytes,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::ReplaceOutcome> {
            self.inner.replace(key, tag, bytes).await
        }

        async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_unit_contract::error::Result<rtdb_blob::DeleteOutcome> {
            self.inner.delete_tagged(key, tag).await
        }

        async fn read(
            &self,
            key: &ObjectKey,
            range: Option<std::ops::Range<u64>>,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Bytes> {
            if key.as_str().ends_with(self.data_key.as_str()) {
                if let Some(ref r) = range {
                    self.read_ranges.lock().push(r.clone());
                }
                self.data_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let active = self.in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(active, std::sync::atomic::Ordering::SeqCst);
                struct InFlightGuard(Arc<std::sync::atomic::AtomicUsize>);
                impl Drop for InFlightGuard {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                let _guard = InFlightGuard(Arc::clone(&self.in_flight));
                if !self.delay.is_zero() {
                    rtdb_effects::system::monotonic().sleep(self.delay).await;
                }
                return self.inner.read(key, range, ctx).await;
            }
            self.inner.read(key, range, ctx).await
        }

        async fn head(
            &self,
            key: &ObjectKey,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::BlobMeta> {
            self.inner.head(key, ctx).await
        }

        async fn get_tagged(
            &self,
            key: &ObjectKey,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Option<(Bytes, rtdb_blob::Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }

        async fn list_page(
            &self,
            prefix: Option<&ObjectKey>,
            continuation: Option<&rtdb_blob::object::ListContinuation>,
            limit: usize,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }

        async fn stage(
            &self,
            key: &ObjectKey,
            payload: rtdb_blob::object::StagePayload,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::UploadToken> {
            self.inner.stage(key, payload).await
        }

        async fn complete(
            &self,
            token: &rtdb_blob::object::UploadToken,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::CreateOutcome> {
            self.inner.complete(token).await
        }

        async fn abort(&self, token: &rtdb_blob::object::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::AbortOutcome> {
            self.inner.abort(token).await
        }

        async fn completed(
            &self,
            token: &rtdb_blob::object::UploadToken,
        ) -> rtdb_unit_contract::error::Result<Option<rtdb_blob::object::BlobMeta>> {
            self.inner.completed(token).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    #[tokio::test]
    async fn cancellation_releases_a_blocked_lookahead_without_a_storage_reply() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let memory = MemoryBudget::new(64);
        let held = memory.reserve(64).unwrap();
        let mut pending = FuturesOrdered::new();
        pending.push_back(async move {
            let _held = held;
            futures::future::pending::<()>().await
        });
        {
            let next = next_prefetched(&cancel, &mut pending);
            futures::pin_mut!(next);
            assert!(futures::poll!(&mut next).is_pending());
            cancel.cancel();
            assert!(matches!(futures::poll!(&mut next), std::task::Poll::Ready(Err(_))));
        }
        drop(pending);
        assert_eq!(memory.used_bytes(), 0);
    }

    /// A file of one page, written as `data_bytes`, with its metadata.
    async fn published_page(
        units: &rtdb_unit_store::memory::MemoryUnits, batch: &arrow_array::RecordBatch, data_bytes: Vec<u8>, memory: &Arc<MemoryBudget>,
    ) -> (CatalogTrie, rtdb_unit_store::StoredUnit) {
        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName};

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaf = meta_builder.write_leaf(batch).unwrap();
        meta_builder.write_iid_branch([Some(leaf), None, None, None]).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, memory).unwrap();
        let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        drop(dir);

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000003/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &ARROW_FILE, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();
        (trie, stored_data)
    }

    /// A sum with a null left its other operand in the file, as our writers did before they cleared their pages.
    #[tokio::test]
    async fn a_page_with_a_value_under_a_null_refuses_a_query_and_no_erase() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_ipc::write_file;
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        const NEXT: i64 = 0x1122_3344_5566_7788;
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(7);
        let event = |id: u8, sum: Value| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([id; 16]),
            system_from: Timestamp(10), valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![id])), ("sum".into(), sum)])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("sum".into(), rtdb_storage_encoding::logical::LogicalType::Maybe(Box::new(Value::I64(0).logical_type()))),
        ]);
        let batch = build_event_batch(&[event(1, Value::Null), event(2, Value::I64(NEXT))], Some(fields), None).unwrap();
        let clear = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let slots = [0, NEXT].map(i64::to_le_bytes).concat();
        let slot = clear.windows(slots.len()).position(|window| window == slots).unwrap();
        for hidden in [0u8, 9] {
            let mut data = clear.clone();
            data[slot] = hidden;
            let units = rtdb_unit_store::memory::MemoryUnits::new();
            let (trie, _) = published_page(&units, &batch, data, &memory).await;
            let storage = Arc::new(BufferPool::new(Arc::new(units.reader(|inner| inner)), 16 << 20, rtdb_effects::system::monotonic()));
            let mut file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let refused = (hidden != 0).then(|| crate::errors::UNCLEARED_PAGE.code());
            let all = ScanProjection::new(vec!["_id".into(), "sum".into()]);
            for _ in 0..2 {
                let scanned = visit_full_trie_events(&storage, &memory, &cancel, &slug, &trie, |_| Ok(())).await;
                assert_eq!(scanned.err().map(|error| error.code), refused);
                let indexed = file.decode_scan_page(0, &memory, None, &all).await;
                assert_eq!(indexed.err().map(|error| error.code), refused);
                // The erase leaves the page in the cache, where the next query is refused as well.
                let erase = memory.overdraft();
                file.decode_opened_event_batch(0, &erase, DataProjection::Full, true).await.unwrap();
                file.decode_event_page_uncached(0, &memory, DataProjection::Full, true).await.unwrap();
            }
            file.decode_scan_page(0, &memory, None, &ScanProjection::new(vec!["_id".into()])).await.unwrap();
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn repeated_scans_hit_decoded_cache_with_one_decode_and_purge_on_erasure() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_ipc::write_file;
        use rtdb_unit_store::memory::MemoryUnits;
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let units = MemoryUnits::new();
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(7);

        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("payload".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let ev = StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([0x22; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(b"hot-key".to_vec())),
                ("payload".into(), Value::Binary(vec![0xAB; 512])),
            ])),
            recency: None,
        };
        let batch = build_event_batch(&[ev], Some(fields), None).unwrap();
        let data_bytes = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let (trie, stored_data) = published_page(&units, &batch, data_bytes, &memory).await;
        let data_key = trie.data_key();

        let data_reads = Arc::new(AtomicU64::new(0));
        let reader_store = Arc::new(units.reader(|inner| {
            Arc::new(DelayedCountingBlobStore {
                inner,
                data_key: data_key.clone(),
                delay: std::time::Duration::ZERO,
                data_reads: Arc::clone(&data_reads),
                in_flight: Arc::new(AtomicUsize::new(0)),
                max_in_flight: Arc::new(AtomicUsize::new(0)),
                read_ranges: Arc::new(parking_lot::Mutex::new(Vec::new())),
            })
        }));
        let storage = Arc::new(BufferPool::new(reader_store, 16 << 20, rtdb_effects::system::monotonic()));

        // 5 identical full scans over the hot persisted page must perform exactly 1 decode and 0 extra blob reads on scans 2..=5!
        let mut reads_after_first = 0u64;
        for scan_idx in 0..5 {
            let mut seen = Vec::new();
            trie_events_in(
                &storage, &memory, &cancel, &slug, &trie,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                None,
                |event| { seen.push(event); Ok(()) },
            ).await.unwrap();
            assert_eq!(seen.len(), 1);
            let StoredOperation::Put(cells) = &seen[0].operation else { panic!("expected put") };
            assert!(cells.contains_key("payload"));
            if scan_idx == 0 {
                reads_after_first = data_reads.load(Ordering::SeqCst);
                assert!(reads_after_first > 0, "cold scan 1 must read from object storage");
            }
        }
        assert_eq!(PageReader::page_decodes(&storage), 1, "5 identical scans must decode only once");
        assert_eq!(data_reads.load(Ordering::SeqCst), reads_after_first, "scans 2..=5 must not hit object storage");
        let stats = storage.budget().decoded_cache_stats();
        assert_eq!(stats.misses, 2, "one rooted index and one data page");
        assert_eq!(stats.hits, 8, "four repeats of both units");
        assert!(stats.resident_bytes > 0);
        assert_eq!(memory.used_bytes(), 0, "query memory must be completely released after scans");

        {
            let metadata = read_query_metadata(&storage, &trie, &memory).await.unwrap();
            let bound = metadata.file.page_directory_bound().unwrap().unwrap();
            let open = |budget: &Arc<MemoryBudget>| PageReader::for_trie(&storage, &trie).unwrap().with_metadata(&metadata, true, budget);
            let first = MemoryBudget::new(bound);
            let second = MemoryBudget::new(bound);
            let first_file = open(&first).unwrap();
            let second_file = open(&second).unwrap();
            assert!(Arc::ptr_eq(first_file.directory().unwrap(), second_file.directory().unwrap()));
            assert!(open(&MemoryBudget::new(bound - 1)).is_err());
            assert_eq!(first.used_bytes(), bound);
            drop(first_file);
            assert_eq!(first.used_bytes(), 0);
            assert_eq!(second.used_bytes(), bound);
            drop(second_file);
            assert_eq!(second.used_bytes(), 0);
        }

        {
            let mut file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let reads = data_reads.load(Ordering::SeqCst);
            file.admit_event_batch(0, &memory, DataProjection::Full, true).await.unwrap();
            assert_eq!(reads, data_reads.load(Ordering::SeqCst));
            let tiny = MemoryBudget::new(1);
            assert!(file.decode_opened_event_batch(0, &tiny, DataProjection::Full, true).await.is_err());
            assert_eq!(tiny.used_bytes(), 0);
            let erase = MemoryBudget::new(0).overdraft();
            let held = erase.reserve(rtdb_budget::memory::ERASE_READ_BYTES).unwrap();
            let (_, large) = file.decode_opened_event_batch(0, &erase, DataProjection::Full, true).await.unwrap();
            assert!(large.bytes() > 0 && erase.used_bytes() == held.bytes(), "an erase that holds all it may still goes through a page");
            drop((held, large));
            let (_, base) = file.decode_opened_event_batch(0, &memory, DataProjection::Full, false).await.unwrap();
            let (_, built) = file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.unwrap();
            assert!(built.bytes() > base.bytes() && base.bytes() > 0);
            file.decode_scan_page(0, &memory, None, &ScanProjection::new(vec!["_id".into(), "payload".into()])).await.unwrap();
            assert_eq!(PageReader::page_decodes(&storage), 1);

            // A pool for another store cannot borrow a page through a shared budget,
            // even with the same published descriptor and already-opened directory.
            let other = Arc::new(BufferPool::with_budget(
                rtdb_unit_store::memory::writer(), Arc::clone(storage.budget()),
            ));
            file.storage = other;
            assert!(file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.is_err());
        }
        assert_eq!(memory.used_bytes(), 0);

        // A projected scan on the same page must not collide with the full decoded entry.
        let id_only = ["_id".to_owned()];
        for _ in 0..3 {
            let mut seen = Vec::new();
            trie_events_in(
                &storage, &memory, &cancel, &slug, &trie,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                Some(&id_only),
                |event| { seen.push(event); Ok(()) },
            ).await.unwrap();
            assert_eq!(seen.len(), 1);
            let StoredOperation::Put(cells) = &seen[0].operation else { panic!("expected put") };
            assert!(cells.contains_key("_id"));
            assert!(!cells.contains_key("payload"), "projected scan must not collide with full cache entry");
        }
        assert_eq!(PageReader::page_decodes(&storage), 2);
        assert_eq!(storage.budget().decoded_cache_stats().entry_count, 3);

        {
            let file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let reads = data_reads.load(Ordering::SeqCst);
            let held = file.point_page(0, &memory, &id_only).await.unwrap();
            let page_only = MemoryBudget::new(held.charge().bytes());
            let header = held.events().header(0).unwrap();
            let gathered = held.into_index_batch().unwrap();
            assert_eq!(gathered.headers(), &[header]);
            assert!(gathered.known_ordered());
            assert!(gathered.consecutive_operations());
            assert_eq!(gathered.page_puts().unwrap().iid_count, 1);
            let again = file.point_page(0, &memory, &id_only).await.unwrap().into_index_batch().unwrap();
            assert!(std::ptr::eq(gathered.page_puts().unwrap().oldest, again.page_puts().unwrap().oldest));
            assert_eq!(again.system_times(), Some((header.system_from, header.system_from)));
            let tight = file.point_page(0, &page_only, &id_only).await.unwrap();
            assert!(tight.into_index_batch().is_err(), "cached headers must still fit this query");
            assert_eq!(page_only.used_bytes(), 0);
            assert!(file.point_page(0, &MemoryBudget::new(1), &id_only).await.is_err());
            assert_eq!(PageReader::page_decodes(&storage), 2);
            assert_eq!(data_reads.load(Ordering::SeqCst), reads);
        }
        assert_eq!(memory.used_bytes(), 0);

        // The narrow scan's selected decode charge is separate from the page backing.
        {
            let mut file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let id_only = ScanProjection::new(Vec::from(id_only));
            let first = file.decode_scan_page(0, &memory, None, &id_only).await.unwrap();
            assert!(file.scan_cache_hint(&id_only)(0));
            let all = ScanProjection::new(vec!["_id".into(), "payload".into()]);
            assert!(!file.opened().unwrap().narrows(&all));
            let full = file.decode_scan_page(0, &memory, None, &all).await.unwrap();
            assert_ne!(first.arrow().schema(), full.arrow().schema());
            assert!(file.opened().unwrap().narrows(&id_only));
            let reads = data_reads.load(Ordering::SeqCst);
            let other = MemoryBudget::new(1 << 20);
            let second = file.decode_scan_page(0, &other, None, &id_only).await.unwrap();
            assert!(std::ptr::eq(first.page_puts().unwrap().oldest, second.page_puts().unwrap().oldest));
            assert_eq!(first.arrow(), second.arrow());
            assert_eq!(PageReader::page_decodes(&storage), 3);
            assert_eq!(data_reads.load(Ordering::SeqCst), reads);
            assert!(file.decode_scan_page(0, &MemoryBudget::new(1), None, &id_only).await.is_err());
            drop(second);
            assert_eq!(other.used_bytes(), 0);
        }
        assert_eq!(memory.used_bytes(), 0);

        // Invalidation purges the full, point and narrow scan entries.
        let purged = PageReader::invalidate_decoded_unit(&storage, &trie.data_key());
        assert_eq!(purged, 3);
        assert_eq!(PageReader::invalidate_decoded_unit(&storage, &trie.metadata_key()), 1);
        let after_erase = storage.budget().decoded_cache_stats();
        assert_eq!(after_erase.resident_bytes, 0);
        assert_eq!(after_erase.entry_count, 0);
        assert_eq!(after_erase.erasure_invalidations, 4);
        assert_eq!(storage.retained_bytes(), 0);

        // A subsequent scan must miss and re-decode because no erased rows survive in the hot cache.
        trie_events_in(
            &storage, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            |_| Ok(()),
        ).await.unwrap();
        assert_eq!(PageReader::page_decodes(&storage), 4);

        let file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
        let wire = file.read_page(0, &memory).await.unwrap();
        let late = wire.decoded_lease().unwrap();
        assert_eq!(PageReader::invalidate_decoded_unit(&storage, &trie.metadata_key()), 1);
        units.writer().puncture_object(&data_key, stored_data.sealed.unwrap().seal).await.unwrap();
        assert_eq!(storage.budget().decoded_cache_stats().entry_count, 0);
        late.publish(&storage, &data_key, || panic!("a revoked lease admitted a late fill"));
        assert!(file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.is_err());
    }

    #[tokio::test]
    async fn bounded_async_prefetch_accelerates_cold_multi_page_scans_and_respects_zone_maps_limit_and_backpressure() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, zone_map::{ValidTimeRange, ZoneMapFilter}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::memory::MemoryUnits;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        const NUM_PAGES: usize = 16;
        const PAGE_DELAY: Duration = Duration::from_millis(10);

        let units = MemoryUnits::new();
        let memory = MemoryBudget::new(32 << 20);
        let slug = TableSlug::for_oid(9);
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("seq".into(), Value::I64(0).logical_type()),
        ]);

        let mut batches = Vec::with_capacity(NUM_PAGES);
        for p in 0..NUM_PAGES {
            let mut iid_bytes = [0u8; 16];
            iid_bytes[0] = (p as u8) << 4;
            iid_bytes[15] = p as u8;
            let lo = (p as i64) * 100 + 10;
            let hi = lo + 50;
            let ev = StoredEvent {
                position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid(iid_bytes),
                system_from: Timestamp(10),
                valid_time: Interval::new(Timestamp(lo), Timestamp(hi)).unwrap(),
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(format!("k-{p:02}").into_bytes())),
                    ("seq".into(), Value::I64(p as i64)),
                ])),
                recency: None,
            };
            batches.push(build_event_batch(&[ev], Some(fields.clone()), None).unwrap());
        }
        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        // Two-level 4-way IID branch tree for all 16 leaves (4 groups of 4 leaves).
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            let children = [
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ];
            sub_branches[g] = Some(meta_builder.write_iid_branch(children).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x77; 32], None, &memory).unwrap();
        let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000004/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &ARROW_FILE, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();

        let make_delayed_pool = || {
            let data_reads = Arc::new(AtomicU64::new(0));
            let in_flight = Arc::new(AtomicUsize::new(0));
            let max_in_flight = Arc::new(AtomicUsize::new(0));
            let read_ranges = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let store = Arc::new(units.reader(|inner| {
                Arc::new(DelayedCountingBlobStore {
                    inner,
                    data_key: data_key.clone(),
                    delay: PAGE_DELAY,
                    data_reads: Arc::clone(&data_reads),
                    in_flight: Arc::clone(&in_flight),
                    max_in_flight: Arc::clone(&max_in_flight),
                    read_ranges: Arc::clone(&read_ranges),
                })
            }));
            let pool = Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic()));
            (pool, data_reads, max_in_flight, read_ranges)
        };

        // 1. Serial baseline over 16 pages x 10ms.
        let (serial_pool, serial_reads, serial_max_conc, _) = make_delayed_pool();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut serial_iids = Vec::new();
        let t0 = Instant::now();
        trie_events_in_with_zone_map_prefetch(
            &serial_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::serial(),
            |ev| { serial_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        let serial_elapsed = t0.elapsed();
        assert_eq!(serial_iids.len(), NUM_PAGES);
        let serial_total_reads = serial_reads.load(Ordering::SeqCst);
        assert!(serial_total_reads >= NUM_PAGES as u64 && serial_total_reads.is_multiple_of(NUM_PAGES as u64));
        let reads_per_page = serial_total_reads / NUM_PAGES as u64;
        assert_eq!(serial_max_conc.load(Ordering::SeqCst), 1);

        // 2. Bounded parallel lookahead prefetch (default lookahead = 6): >= 3x faster & identical deterministic row order!
        let (prefetch_pool, prefetch_reads, prefetch_max_conc, _) = make_delayed_pool();
        let mut prefetch_iids = Vec::new();
        let t1 = Instant::now();
        trie_events_in_with_zone_map_prefetch(
            &prefetch_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default(),
            |ev| { prefetch_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        let prefetch_elapsed = t1.elapsed();
        assert_eq!(prefetch_iids, serial_iids, "prefetched scan must preserve exact deterministic row order");
        assert_eq!(prefetch_reads.load(Ordering::SeqCst), serial_total_reads);
        let peak = prefetch_max_conc.load(Ordering::SeqCst);
        assert!(peak >= 4 && peak <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES, "expected bounded concurrency in 4..=6, got {peak}");
        assert!(
            serial_elapsed >= prefetch_elapsed.saturating_mul(3),
            "expected >= 3x speedup: serial={serial_elapsed:?}, prefetch={prefetch_elapsed:?}",
        );

        // 3. Zone-map pruning integration: 12 pruned pages get ZERO prefetches!
        let (pruned_pool, pruned_reads, _, _) = make_delayed_pool();
        let mut pruned_stats = ZoneMapPruningStats::default();
        let mut pruned_iids = Vec::new();
        // Valid-time window [410, 760) overlaps ONLY pages 4, 5, 6, 7.
        let window = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(410, 760).unwrap());
        trie_events_in_with_zone_map_prefetch(
            &pruned_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &window,
            Some(&mut pruned_stats),
            PrefetchConfig::default(),
            |ev| { pruned_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(pruned_iids, serial_iids[4..8]);
        assert_eq!(pruned_stats.pages_skipped_valid_time, 12);
        assert_eq!(pruned_stats.pages_decoded, 4);
        assert_eq!(pruned_reads.load(Ordering::SeqCst), 4 * reads_per_page, "pruned pages must NEVER be prefetched");

        // 4. Early LIMIT 1 cancellation stops promptly and never prefetches pages past the lookahead window!
        let (limit_pool, limit_reads, _, _) = make_delayed_pool();
        let limit_cancel = tokio_util::sync::CancellationToken::new();
        let mut got = Vec::new();
        let t_limit = Instant::now();
        let res = trie_events_in_with_zone_map_prefetch(
            &limit_pool, &memory, &limit_cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default(),
            |ev| {
                got.push(ev.iid);
                limit_cancel.cancel();
                Ok(())
            },
        ).await;
        let limit_elapsed = t_limit.elapsed();
        assert!(res.is_err());
        assert_eq!(got, vec![serial_iids[0]]);
        assert!(
            limit_reads.load(Ordering::SeqCst) <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES as u64 * reads_per_page,
            "early exit must not prefetch past lookahead window (got {} reads)",
            limit_reads.load(Ordering::SeqCst),
        );
        assert!(
            limit_elapsed < serial_elapsed / 2,
            "early LIMIT exit must stop promptly: limit={limit_elapsed:?}, serial={serial_elapsed:?}",
        );

        // 5. Strict max_in_flight_bytes backpressure caps concurrency to 1 when budget is tight.
        let (bp_pool, bp_reads, bp_max_conc, _) = make_delayed_pool();
        let mut bp_iids = Vec::new();
        trie_events_in_with_zone_map_prefetch(
            &bp_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default().with_max_in_flight_bytes(1),
            |ev| { bp_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(bp_iids, serial_iids);
        assert_eq!(bp_reads.load(Ordering::SeqCst), serial_total_reads);
        assert_eq!(bp_max_conc.load(Ordering::SeqCst), 1, "tight max_in_flight_bytes must cap concurrency to 1");
    }

    #[tokio::test]
    async fn decoded_batch_cache_accounts_unique_buffers_without_multi_column_bloat() {
        use rtdb_unit_contract::key::ObjectKey;
        use rtdb_catalog::{CatalogTrie, proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::cache::BufferPool;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{coord::Version, id::{Iid, StatsSeed}, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};

        const NUM_PAGES: usize = 16;
        const ROWS_PER_PAGE: usize = 32;
        const EXTRA_COLS: usize = 20;

        let mut fields = StructFields::from([("_id".into(), Value::Binary(Vec::new()).logical_type())]);
        for c in 0..EXTRA_COLS {
            fields.insert(format!("c{c:02}"), Value::Utf8(String::new()).logical_type());
        }

        let mut batches = Vec::with_capacity(NUM_PAGES);
        for p in 0..NUM_PAGES {
            let mut events = Vec::with_capacity(ROWS_PER_PAGE);
            for r in 0..ROWS_PER_PAGE {
                let mut doc = StructFields::from([("_id".into(), Value::Binary(format!("k-{p:02}-{r:03}").into_bytes()))]);
                for c in 0..EXTRA_COLS {
                    doc.insert(format!("c{c:02}"), Value::Utf8(format!("payload-{p:02}-{r:03}-{c:02}-abcdefgh")));
                }
                let mut iid_bytes = [0u8; 16];
                iid_bytes[0] = p as u8;
                iid_bytes[1] = r as u8;
                events.push(StoredEvent {
                    position: None,
                    origin: None,
                    commit_position: 0,
                    entity_key: None,
                    iid: Iid(iid_bytes),
                    system_from: Timestamp(10),
                    valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
                    operation: StoredOperation::Put(doc),
                    recency: None,
                });
            }
            batches.push(build_event_batch(&events, Some(fields.clone()), None).unwrap());
        }

        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let raw_data_len = data_bytes.len();
        let memory = MemoryBudget::new(32 << 20);
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, &memory).unwrap();

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            sub_branches[g] = Some(meta_builder.write_iid_branch([
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ]).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let store = rtdb_unit_store::memory::writer();
        // Size the buffer pool generously enough for 2x raw file size, but far below 15-25x bloat!
        let pool_budget = (raw_data_len * 8).max(4 << 20);
        let pool = Arc::new(BufferPool::new(store, pool_budget, rtdb_effects::system::monotonic()));

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000019/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let stored_data = pool.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = pool.object_store().put_unit(&meta_unit, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            ..Default::default()
        }).unwrap();

        let slug = rtdb_format_keys::table_keys::TableSlug::recorded("wide_cache_test").unwrap();
        // The caller's budget funds the decode: one with room for the stored bytes alone refuses, and caches nothing.
        let tight = MemoryBudget::new(usize::try_from(stored_meta.length).unwrap());
        assert!(KeyedTrie::open(&pool, &tight, &slug, &trie).await.is_err());
        assert_eq!(tight.used_bytes(), 0);
        assert_eq!(pool.budget().decoded_cache_stats().entry_count, 0);
        let keyed = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        let mut keyed = keyed;
        keyed.ensure_open(&memory).await.unwrap();
        let metadata = pool.budget().decoded_cache_stats();
        assert_eq!(metadata.entry_count, 1);

        for p in 0..NUM_PAGES {
            let (_batch, _, _res) = keyed.opened_event_batch(p, &memory, None).await.unwrap();
        }
        let stats = pool.budget().decoded_cache_stats();
        assert_eq!(stats.entry_count, NUM_PAGES + 1, "all {NUM_PAGES} wide pages plus trie metadata must remain resident without eviction");
        assert_eq!(stats.evictions, 0, "modest budget must not LRU-thrash 16 wide pages");
        let page_bytes = stats.resident_bytes - metadata.resident_bytes;
        assert!(
            page_bytes <= raw_data_len * 2,
            "the event pages are charged {page_bytes} bytes for a file of {raw_data_len}, and the metadata {}",
            metadata.resident_bytes,
        );
        // The metadata is charged the bound that its decode reserved, not what it holds.
        assert!(
            metadata.resident_bytes <= usize::try_from(stored_meta.length).unwrap() * 16 + (128 << 10),
            "the metadata is charged {} bytes for {} stored ones",
            metadata.resident_bytes,
            stored_meta.length,
        );

        let decodes_after_warm = PageReader::page_decodes(&pool);
        for p in 0..NUM_PAGES {
            let (_batch, _, _res) = keyed.opened_event_batch(p, &memory, None).await.unwrap();
        }
        assert_eq!(
            PageReader::page_decodes(&pool),
            decodes_after_warm,
            "repeat pass over all 16 pages must hit DecodedBatchCache with 0 re-decodes",
        );
        assert_eq!(pool.budget().decoded_cache_stats().hits, NUM_PAGES as u64);

        // Repeat KeyedTrie::open + membership probes must hit DecodedBatchCache with 0 blob misses and purge on erasure.
        let sample_iid = {
            let mut b = [0u8; 16];
            b[0] = 0;
            b[1] = 0;
            Iid(b)
        };
        let absent_iid = Iid([0xff; 16]);
        assert!(keyed.admits_points(0, &[sample_iid], &memory).await.unwrap());
        assert!(!keyed.admits_points(0, &[absent_iid], &memory).await.unwrap());

        let misses_before_warm_meta = pool.budget().misses();
        let hits_before_warm_meta = pool.budget().decoded_cache_stats().hits;
        let reopened = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        assert!(reopened.admits_points(0, &[sample_iid], &memory).await.unwrap());
        assert!(!reopened.admits_points(0, &[absent_iid], &memory).await.unwrap());
        assert_eq!(pool.budget().misses(), misses_before_warm_meta, "warm metadata + membership hits must incur 0 blob misses");
        assert!(pool.budget().decoded_cache_stats().hits > hits_before_warm_meta);

        let meta_key = trie.metadata_key();
        let data_key = trie.data_key();
        assert!(pool.budget().invalidate_decoded_unit(&meta_key) >= 1);
        assert_eq!(pool.budget().invalidate_decoded_unit(&data_key), NUM_PAGES);
        let after_purge = pool.budget().decoded_cache_stats();
        assert_eq!(after_purge.entry_count, 0);
        assert_eq!(after_purge.resident_bytes, 0);
    }

    async fn sealed_parquet_fixture() -> (Arc<BufferPool>, Arc<MemoryBudget>, rtdb_catalog::proto::publication::File) {
        sealed_parquet_fixture_with_leaves(2).await
    }

    /// A Parquet file of two pages whose metadata has `leaves` leaves.
    async fn sealed_parquet_fixture_with_leaves(
        leaves: usize,
    ) -> (Arc<BufferPool>, Arc<MemoryBudget>, rtdb_catalog::proto::publication::File) {
        use rtdb_catalog::proto::publication;
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, metadata::MetadataBuilder, PARQUET_FILE, parquet::{ParquetWriteOptions, write_parquet_pages}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{coord::Version, id::StatsSeed, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{
            calendar::CivilDate,
            logical::{LogicalType, ScalarType},
            ordered::StructFields,
            value::Value,
}, rtdb_value::time::Interval};

        let fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("label".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let make_event = |id: u8, text: &str| StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::ALL,
            recency: Some(Timestamp(200)),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("label".into(), Value::Utf8(text.into())),
            ])),
        };
        let b0 = build_event_batch(&[make_event(0x10, "cold-a")], Some(fields.clone()), None).unwrap();
        let b1 = build_event_batch(&[make_event(0x50, "cold-b")], Some(fields), None).unwrap();

        let parquet_bytes = write_parquet_pages(
            b0.schema_ref(),
            [&b0, &b1],
            ParquetWriteOptions::indexed_cold(),
            &rtdb_budget::memory::MemoryBudget::new(1 << 30),
        )
        .unwrap();

        let mut meta_builder = MetadataBuilder::new(true, true, StatsSeed::from_subkey(&[1u8; 32]));
        let l0 = meta_builder.write_leaf(&b0).unwrap();
        let l1 = (leaves == 2).then(|| meta_builder.write_leaf(&b1).unwrap());
        meta_builder.write_iid_branch([Some(l0), l1, None, None]).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 30);
        // No writer makes an index without a root, so its stored form is made by hand.
        let meta_bytes = if leaves == 0 {
            let empty = arrow_array::RecordBatch::new_empty(Arc::clone(metadata.schema()));
            rtdb_ipc::write_file_pages(metadata.schema(), [&empty], &budget).unwrap()
        } else {
            metadata.write(&budget).unwrap()
        };

        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(store, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let stored_data = pool.object_store().put_unit(&data_unit, &PARQUET_FILE, parquet_bytes.into()).await.unwrap();
        let stored_meta = pool.object_store().put_unit(&meta_unit, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

        let trie_key = TrieKey::new(2, Some(CivilDate::from_epoch_day(10).unwrap()), vec![], Version(5)).unwrap();
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                sealed: rtdb_catalog::sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                version: None,
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                sealed: rtdb_catalog::sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                version: None,
            }),
            trie_key: Some(trie_key.to_string()),
            ..Default::default()
        };
        (pool, memory, descriptor)
    }

    #[tokio::test]
    async fn query_metadata_hits_still_require_the_publication_coverage_pool_and_reader_grant() {
        let (pool, memory, descriptor) = sealed_parquet_fixture().await;
        let (pool, io) = pool.observe_io();
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let first = read_query_metadata(&pool, &trie, &memory).await.unwrap();
        let bound = memory.used_bytes();
        assert!(bound > 0);
        assert_eq!(io.transfers(), 1);
        let second = MemoryBudget::new(bound);
        let warm = read_query_metadata(&pool, &trie, &second).await.unwrap();
        assert!(Arc::ptr_eq(&first.file, &warm.file));
        drop(first);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(second.used_bytes(), bound);
        drop(warm);
        assert_eq!(second.used_bytes(), 0);
        assert!(read_query_metadata(&pool, &trie, &MemoryBudget::new(bound - 1)).await.is_err());
        assert_eq!(io.transfers(), 1);

        let other = Arc::new(BufferPool::with_budget(rtdb_unit_store::memory::writer(), Arc::clone(pool.budget())));
        assert!(read_query_metadata(&other, &trie, &memory).await.is_err());
        let mut wrong = trie.clone();
        wrong.metadata_file.expected.as_mut().unwrap().sha256[0] ^= 1;
        assert!(read_query_metadata(&pool, &wrong, &memory).await.is_err());
        let mut wrong = trie.clone();
        wrong.metadata.get_or_insert_default().row_count = Some(3);
        assert!(read_query_metadata(&pool, &wrong, &memory).await.is_err());
        let mut wrong = trie.clone();
        wrong.run_index = Some(rtdb_format::run_index::RunIndexRef { prefix_length: 12 });
        assert!(read_query_metadata(&pool, &wrong, &memory).await.is_err());
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(pool.budget().invalidate_decoded_unit(&trie.metadata_key()), 1);
        let prior = io.transfers();
        read_query_metadata(&pool, &trie, &memory).await.unwrap();
        assert_eq!(io.transfers(), prior + 1);
        read_metadata(&pool, trie.metadata_key(), Some(&trie), &memory).await.unwrap();
        assert_eq!(io.transfers(), prior + 2, "inspection reads through the query cache");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn warm_keyed_open_reuses_tagged_and_detected_parquet_without_reads() {
        use rtdb_format_keys::DataFormat;
        let slug = TableSlug::recorded("public$cold").unwrap();
        for tagged in [true, false] {
            let (pool, memory, mut descriptor) = sealed_parquet_fixture().await;
            if tagged {
                let mut metadata = rtdb_format::trie::proto::TrieMetadata::default();
                metadata.record_format(DataFormat::Parquet);
                descriptor.summary.get_or_insert_default().metadata = Some(metadata);
            }
            let trie = CatalogTrie::published(&descriptor).unwrap();
            assert_eq!(trie.data_format, tagged.then_some(DataFormat::Parquet));
            FORMAT_DETECTIONS.set(0);
            let first = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
            assert_eq!(first.file.known_format, Some(DataFormat::Parquet));
            assert_eq!(FORMAT_DETECTIONS.get(), usize::from(!tagged));
            let misses = pool.budget().misses();
            let hits = pool.budget().decoded_cache_stats().hits;
            FORMAT_DETECTIONS.set(0);
            let warm = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
            assert_eq!(warm.file.known_format, Some(DataFormat::Parquet));
            assert_eq!(FORMAT_DETECTIONS.get(), 0);
            assert_eq!(pool.budget().misses(), misses);
            assert_eq!(pool.budget().decoded_cache_stats().hits, hits + 1);
        }
    }

    #[tokio::test]
    async fn a_parquet_file_that_is_not_the_published_one_is_refused() {
        let (pool, memory, mut descriptor) = sealed_parquet_fixture().await;
        descriptor.data.as_mut().unwrap().sha256 = Some(vec![7; 32]);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        assert!(PageReader::for_trie(&pool, &trie).unwrap().open_event_file(&memory).await.is_err());
        let slug = TableSlug::recorded("public$cold").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let visited = visit_full_trie_events(&pool, &memory, &cancel, &slug, &trie, |_| panic!("a page of it was read")).await;
        assert!(visited.is_err());
    }

    #[tokio::test]
    async fn a_data_file_of_another_length_than_its_directory_records_is_a_corrupt_object() {
        let (pool, _, descriptor) = sealed_parquet_fixture().await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let reader = PageReader::for_trie(&pool, &trie).unwrap();
        let length = reader.published_size.unwrap();
        reader.check_directory_length(length).unwrap();
        let refused = reader.check_directory_length(length + 1).unwrap_err();
        assert!(refused.has_detail(public::CORRUPT_OBJECT));
        assert_eq!(refused.context.get("key"), Some(&trie.data_key().to_string().into()));
    }

    #[tokio::test]
    async fn a_parquet_file_with_a_page_that_its_metadata_leaves_out_is_a_corrupt_object() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        let mut keyed = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        let mut routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
        for refused in [keyed.ensure_open(&memory).await.unwrap_err(), routed.file.page_rows(0, &memory).await.unwrap_err()] {
            assert!(refused.has_detail(public::CORRUPT_OBJECT));
            assert_eq!(refused.context.get("page"), Some(&1usize.into()));
            assert_eq!(refused.context.get("key"), Some(&trie.data_key().to_string().into()));
        }
    }

    #[tokio::test]
    async fn an_index_without_a_root_is_refused_and_told_once() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(0).await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let store = pool.object_store().as_ref().clone().with_damage_told_to(recorder.clone());
        let pool = Arc::new(BufferPool::new(Arc::new(store), 8 << 20, rtdb_effects::system::monotonic()));
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        for _ in 0..2 {
            let refused = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.err().unwrap();
            assert!(refused.has_detail(public::CORRUPT_OBJECT));
            assert_eq!(refused.context.get("key"), Some(&trie.metadata_key().to_string().into()));
            assert!(KeyedTrie::open(&pool, &memory, &slug, &trie).await.err().unwrap().has_detail(public::CORRUPT_OBJECT));
            assert!(read_metadata(&pool, trie.metadata_key(), Some(&trie), &memory).await.is_err());
        }
        assert_eq!(recorder.take().len(), 1);
    }

    #[tokio::test]
    async fn an_index_that_leads_to_fewer_rows_than_the_catalog_records_is_refused_before_the_data_is_opened() {
        let (pool, memory, mut descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let rows = |rows| Some(rtdb_format::trie::proto::TrieMetadata { row_count: Some(rows), ..Default::default() });
        let slug = TableSlug::recorded("public$cold").unwrap();
        descriptor.summary.get_or_insert_default().metadata = rows(2);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        assert!(KeyedTrie::open(&pool, &memory, &slug, &trie).await.err().unwrap().has_detail(public::CORRUPT_OBJECT));
        assert!(route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| false).await.is_err());
        descriptor.summary.get_or_insert_default().metadata = rows(1);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
    }

    #[tokio::test]
    async fn many_reads_of_a_damaged_file_raise_one_incident() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let store = pool.object_store().as_ref().clone().with_damage_told_to(recorder.clone());
        let pool = Arc::new(BufferPool::new(Arc::new(store), 8 << 20, rtdb_effects::system::monotonic()));
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        for _ in 0..2 {
            let mut routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
            routed.file.page_rows(0, &memory).await.unwrap_err();
        }
        let told = recorder.take();
        assert_eq!(told.len(), 1);
        assert!(told[0].detail.contains(trie.data_key().as_str()), "{}", told[0].detail);
    }

    #[tokio::test]
    async fn a_stored_arrow_file_whose_footer_does_not_decode_is_a_corrupt_object() {
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::object::PhysicalObjectName;
        let (pool, memory, _) = sealed_parquet_fixture().await;
        let bytes = [b"ARROW1\0\0".as_slice(), &[0xff; 8], &8i32.to_le_bytes(), b"ARROW1"].concat();
        let name: PhysicalObjectName = "~objects/00000000000040008000000000000031/01".parse().unwrap();
        let key = ObjectKey::new(name.to_string()).unwrap();
        pool.object_store().put_unit(&UnitName::new(key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, bytes.into()).await.unwrap();
        let refused = PageReader::new(&pool, key.clone()).open(&memory).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::CORRUPT_DATA_FILE.code());
        assert_eq!(refused.context.get("key"), Some(&key.to_string().into()));
    }

    #[tokio::test]
    async fn sealed_parquet_cold_run_reads_through_buffer_pool_and_page_reader() {
        use rtdb_format_keys::DataFormat;
        let (pool, memory, descriptor) = sealed_parquet_fixture().await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let reader = PageReader::for_trie(&pool, &trie).unwrap();
        assert_eq!(reader.detect_format(&memory).await.unwrap(), DataFormat::Parquet);
        let (event_file, _res) = reader.open_event_file(&memory).await.unwrap();
        assert_eq!(event_file.format(), DataFormat::Parquet);
        assert_eq!(event_file.page_count(), 2);

        let slug = TableSlug::recorded("public$cold").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut visited_iids = Vec::new();
        visit_full_trie_events(&pool, &memory, &cancel, &slug, &trie, |batch| {
            for row in 0..batch.len() {
                visited_iids.push(batch.read_event(row)?.iid);
            }
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(visited_iids, vec![Iid([0x10; 16]), Iid([0x50; 16])]);

        let routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
        assert!(routed.pages.values().all(|(_, rows)| *rows == Some(1)), "the leaves record the rows of their pages");
        let mut routed_iids = Vec::new();
        visit_routed(
            routed,
            &memory,
            &cancel,
            crate::persisted::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            Some(&["label".to_string()]),
            None,
            |event| {
                routed_iids.push(event.iid);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(routed_iids, vec![Iid([0x10; 16]), Iid([0x50; 16])]);
    }
