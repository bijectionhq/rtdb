use crate::standing::ReceiptKey;
use rtdb_store::register::{GrantClass, ScopeKind, WriteDiscipline};
use rtdb_value::coord::Version;
use super::*;
use std::sync::Arc;
use rtdb_writer::due::{DueSet, ReportPosition};

#[test]
fn caller_chosen_birth_uses_the_public_reservation_horizon() {
    let first_millis = 23_456;
    let held = Provisioned::held_from(first_millis);
    assert_eq!(held, first_millis * 1000 + rtdb_history::lineage::UNBORN_HOLD_MICROS);
    assert_eq!(witness_step::asked_at(held, UNBORN_HOLD_MICROS), first_millis * 1000);
    assert_eq!(Provisioned::held_from(i64::MAX), i64::MAX);
    assert_eq!(Provisioned::held_from(i64::MIN), i64::MIN);
}

#[tokio::test]
async fn member_lookup_skips_unreadable_records_and_reports_a_truncated_prefix() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("membership");
    let corrupt = records.member_key(&pool, &NodeId::new("0000")).unwrap();
    records
        .store()
        .create(corrupt.as_str(), b"unreadable".as_slice())
        .await
        .unwrap();

    let beyond_bound = MEMBER_PAGE_LIMIT.get();
    for index in 1..=beyond_bound {
        let node = NodeId::new(format!("{index:04}"));
        let key = records.member_key(&pool, &node).unwrap();
        let member = MemberRecord {
            node,
            instance: Default::default(),
            revision: None,
            zone: "z".into(),
            role: MemberRole::Worker {
                addr: "[fd00::1]:1".into(), serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
            expires_at_millis: 100,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        if index == 1 {
            let wrong_key = records.member_key(&pool, &NodeId::new("0000-copy")).unwrap();
            let wrong_member = MemberRecord {
                node: NodeId::new("mismatched"),
                ..member.clone()
            };
            records.members().create(&wrong_key, &wrong_member).await.unwrap();
        }
        assert!(matches!(
            records.members().create(&key, &member).await.unwrap(),
            CasOutcome::Applied(_)
        ));
    }

    let clock = rtdb_effects::system::monotonic();
    let until = ReadBefore::within(clock.as_ref(), crate::timing::ACT_TIMEOUT);
    let mut nodes = BTreeSet::new();
    let partial = records.observe_member_page(&pool, until, |member| {
        nodes.insert(member.node);
    }).await.unwrap();
    assert!(matches!(partial, ProbeCoverage::Incomplete));
    assert!(nodes.contains(&NodeId::new("0001")));
    assert!(!nodes.contains(&NodeId::new(format!("{beyond_bound:04}"))));

    let dotted_pool = Pool::new("dotted");
    let hidden = NodeId::new(".member");
    assert_eq!(records.member_key(&dotted_pool, &hidden).unwrap_err().code, rtdb_store::errors::KEY);
    let dotted = NodeId::new("dot.member");
    let register = records.members();
    let mut member = register.read(&records.member_key(&pool, &NodeId::new("0001")).unwrap())
        .await.unwrap().unwrap().value;
    member.node = dotted.clone();
    register.create(&records.member_key(&dotted_pool, &dotted).unwrap(), &member).await.unwrap();
    let mut nodes = Vec::new();
    assert!(matches!(records.observe_member_page(&dotted_pool, until, |ad| nodes.push(ad.node)).await.unwrap(),
        ProbeCoverage::Complete));
    assert_eq!(nodes, [dotted]);

    let absent = records.observe_member_page(&Pool::new("empty"), until, |_| panic!("Unexpected member"))
        .await.unwrap();
    assert!(matches!(absent, ProbeCoverage::Complete));
}

/// SHARD-v2 R60 §8: a declared loss at N = 1 states no cut, interval or cause, and its receipt names none of them.
#[test]
fn an_n1_loss_receipt_names_no_cut_interval_or_cause() {
    #[derive(Serialize)]
    enum Stated {
        Lost { database: Db, successor: Db, writer_epoch: u64, pool: Pool, end_position: u64, birth_bytes: Vec<u8> },
    }
    let (database, successor) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
    let pool = Pool::new("p1");
    let lost = LifecycleOutcome::Lost {
        database, successor, writer_epoch: 3, pool: pool.clone(), end_position: 41, birth_bytes: vec![1, 2], cut: None, undone: None, cause: None,
    };
    let stated = serde_json::to_vec(&Stated::Lost { database, successor, writer_epoch: 3, pool, end_position: 41, birth_bytes: vec![1, 2] }).unwrap();
    assert_eq!(serde_json::to_vec(&lost).unwrap(), stated);
    assert_eq!(serde_json::from_slice::<LifecycleOutcome>(&stated).unwrap(), lost);
}

/// SHARD-v2 R60 S7: a home-loss receipt carries its cut, its undone interval and its cause, and round-trips them.
#[test]
fn a_home_loss_receipt_states_its_cut_interval_and_cause() {
    let (database, successor) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
    let lost = LifecycleOutcome::Lost {
        database, successor, writer_epoch: 3, pool: Pool::new("p1"), end_position: 41, birth_bytes: vec![1],
        cut: Some(LossCut { version: 30, time_micros: Some(5) }),
        undone: Some(UndoneInterval { after: 30, through: 44, owners: vec![0, 2] }),
        cause: Some(LostHome { lost: database, successor, first_version: (1 << 32) + 1 }),
    };
    let bytes = serde_json::to_vec(&lost).unwrap();
    for field in ["\"cut\"", "\"undone\"", "\"cause\"", "\"first_version\""] {
        assert!(String::from_utf8_lossy(&bytes).contains(field), "{field}");
    }
    assert_eq!(serde_json::from_slice::<LifecycleOutcome>(&bytes).unwrap(), lost);
}


fn one_log_receipt() -> RestoreReceipt {
    let scope = ServingScope {
        r#ref: ScopeRef { database_id: Db(Uuid::from_u128(1)), writer_epoch: 3 },
        pool: Pool::new("p1"),
        cell: Cell::new("c1"),
    };
    RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None, marker_home_lsn: None, }
}

#[test]
fn a_receipt_of_one_log_keeps_its_bytes_without_the_fields_of_a_restore_of_shards() {
    let receipt = one_log_receipt();
    let bytes = serde_json::to_value(&receipt).unwrap();
    let keys: BTreeSet<&str> = bytes.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(keys, BTreeSet::from(["predecessor", "successor", "restored"]), "SHARD-v2 R60 S7: N = 1 writes no new field");
    let mut earlier = bytes.clone();
    earlier.as_object_mut().unwrap().retain(|key, _| key != "cut" && key != "undone" && key != "cause");
    assert_eq!(serde_json::from_value::<RestoreReceipt>(earlier).unwrap(), receipt, "a receipt written before S7 reads as one log's");
}


#[test]
fn every_control_family_has_unique_name_and_rtdb_cell_owner() {
    let mut names = BTreeSet::new();
    for family in ControlFamily::ALL {
        let decl = family.declaration();
        assert_eq!(decl.owner().as_str(), "rtdb-cell");
        assert!(names.insert(decl.family()), "duplicate family name {}", decl.family());
        let key = family.key("scope-1", &["item"]).unwrap();
        assert!(key.as_str().starts_with("rtdb/"));
    }
}

#[test]
fn routes_are_control_owned_and_name_binding_is_cell_create_only() {
    let binding = ControlFamily::NameBinding.declaration();
    assert_eq!((binding.scope_kind(), binding.grant_class()), (ScopeKind::Cell, GrantClass::CellCreateOnly));
    assert!(ControlFamily::NameBinding.key("c1", &["item"]).unwrap().as_str().starts_with("rtdb/cell/c1/cell-create/rtdb-cell/"));

    for family in [ControlFamily::Route, ControlFamily::RouteName, ControlFamily::RouteJournal, ControlFamily::RouteJournalBounds,
        ControlFamily::RoutePoolClosure, ControlFamily::RoutePoolReference]
    {
        let decl = family.declaration();
        assert_eq!((decl.scope_kind(), decl.grant_class()), (ScopeKind::Cell, GrantClass::CellAdmin));
        assert!(family.key("c1", &["item"]).unwrap().as_str().starts_with("rtdb/cell/c1/cell-admin/rtdb-cell/"));
    }

    let cell_only = ControlFamily::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "probe", 1);
    assert_eq!(cell_only.scope_kind(), ScopeKind::Cell);
    assert_eq!(cell_only.grant_class(), GrantClass::CellCreateOnly);

    let pool_only = ControlFamily::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "probe", 1);
    assert_eq!(pool_only.scope_kind(), ScopeKind::Pool);
    assert_eq!(pool_only.grant_class(), GrantClass::PoolCreateOnly);
}

#[test]
fn membership_history_shares_one_write_discipline_and_keeps_each_retention_prefix() {
    for (record, name) in [
        (MembershipHistory::Delta, "membership-log"),
        (MembershipHistory::Checkpoint, "membership-view"),
    ] {
        let family = ControlFamily::MembershipHistory(record);
        assert_eq!(family.declaration().grant_class(), GrantClass::PoolMutable);
        assert_eq!(family.declaration().write_discipline(), WriteDiscipline::CreateThenDelete);
        assert_eq!(family.key("p1", &["probe"]).unwrap().as_str(), format!("rtdb/pool/p1/pool-mutable/rtdb-cell/{name}/probe"));
    }
}

#[test]
fn history_policy_enforces_pool_cap_and_default() {
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    assert_eq!(policy.resolve(None).unwrap(), Duration::from_secs(3600));
    assert_eq!(policy.resolve(Some(Duration::from_secs(7200))).unwrap(), Duration::from_secs(7200));
    assert!(policy.resolve(Some(Duration::from_secs(0))).is_err());
    assert!(policy.resolve(Some(Duration::from_secs(86_401))).is_err());
}

#[test]
fn a_window_shorter_than_the_longest_retry_horizon_is_refused() {
    let hour = rtdb_tx::ledger::DEFAULT_MAX_RETRY_WINDOW;
    let short = hour - Duration::from_nanos(1);
    let policy = HistoryPolicy::default();
    policy.check(hour).unwrap();
    for refused in [policy.check(short), policy.asked(Some(short)).map(drop), policy.resolve(Some(short)).map(drop)] {
        assert_eq!(refused.unwrap_err().code, rtdb_fold_persisted::errors::HISTORY_WINDOW);
    }
    assert!(HistoryPolicy::new(short, 24 * hour).is_err());
    assert!(HistoryPolicy::new(short, short).is_err());
    HistoryPolicy::new(hour, hour).unwrap();
}

#[test]
fn a_policy_admits_no_window_that_storage_does_not_keep() {
    let most = rtdb_history::history_pin::MAX_HISTORY_WINDOW;
    let policy = HistoryPolicy::default();
    policy.check(most).unwrap();
    assert_eq!(policy.check(most + Duration::from_secs(1)).unwrap_err().code, rtdb_fold_persisted::errors::HISTORY_WINDOW);
    assert!(HistoryPolicy::new(most, most + Duration::from_secs(1)).is_err());
}

#[test]
fn a_fork_that_asks_for_no_window_takes_no_default() {
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    assert_eq!(policy.asked(None).unwrap(), None);
    assert_eq!(policy.asked(Some(Duration::from_secs(7200))).unwrap(), Some(Duration::from_secs(7200)));
    assert!(policy.asked(Some(Duration::ZERO)).is_err());
    assert!(policy.asked(Some(Duration::from_secs(86_401))).is_err());
}

#[test]
fn only_a_closed_reserved_fork_asks_its_parent() {
    use super::fork_step::{ForkAudience, OwnAudience, fork_audience};

    for reserved in [false, true] {
        assert_eq!(fork_audience(OwnAudience::Admits, reserved), ForkAudience::Admits);
        assert_eq!(fork_audience(OwnAudience::Refuses, reserved), ForkAudience::Refuses);
    }
    assert_eq!(fork_audience(OwnAudience::Closed, false), ForkAudience::Refuses);
    assert_eq!(fork_audience(OwnAudience::Closed, true), ForkAudience::AsksParent);
}

#[test]
fn a_reservation_names_its_original_pool_only_for_the_exact_child_binding() {
    use super::fork_step::reservation_pool;

    let pool = Some(Pool::new("original"));
    assert_eq!(reservation_pool(false, true, pool.clone()), None);
    assert_eq!(reservation_pool(true, false, pool.clone()), None);
    assert_eq!(reservation_pool(true, true, None::<Pool>), None);
    assert_eq!(reservation_pool(true, true, pool.clone()), pool);
}

#[test]
fn fork_retry_key_has_a_single_timestamp_and_nonce_encoding() {
    let mut bytes = [3; 32];
    bytes[..8].copy_from_slice(&123_i64.to_be_bytes());
    let key = ForkRetryKey::from_wire(&bytes).unwrap();
    assert_eq!(key.wire_bytes(), bytes);
    assert_eq!(key.receipt_key("caller").issued_at_millis, 123);
    assert!(ForkRetryKey::from_wire(&bytes[..24]).is_err());
    assert!(ForkRetryKey::from_wire(&[0; 33]).is_err());
    for millis in [0_i64, i64::MAX] {
        bytes[..8].copy_from_slice(&millis.to_be_bytes());
        let key = ForkRetryKey::from_wire(&bytes).unwrap();
        let receipt = key.receipt_key("caller");
        assert_eq!(receipt.issued_at_millis, millis);
        assert_eq!(ForkRetryKey::of_reservation(&receipt).unwrap().wire_bytes(), bytes);
    }
    bytes[0] = 0xff;
    assert!(ForkRetryKey::from_wire(&bytes).is_err());
}

#[test]
fn a_fork_reservation_names_exactly_one_retry_key() {
    let mut bytes = [0xab; 32];
    bytes[..8].copy_from_slice(&123_i64.to_be_bytes());
    let key = ForkRetryKey::from_wire(&bytes).unwrap();
    let reservation = key.receipt_key("caller");
    assert_eq!(ForkRetryKey::of_reservation(&reservation), Some(key));
    let uppercase = ReceiptKey { key: reservation.key.to_uppercase(), ..reservation.clone() };
    let other_time = ReceiptKey { issued_at_millis: 124, ..reservation.clone() };
    let short = ReceiptKey { key: reservation.key[..62].to_owned(), ..reservation.clone() };
    let signed_digit = ReceiptKey { key: format!("+0{}", &reservation.key[2..]), ..reservation.clone() };
    let attach = ReceiptKey { key: format!("attach-{}", reservation.key), ..reservation };
    let discard = key.discard_receipt_key("caller");
    assert_eq!((discard.issued_at_millis, discard.principal.as_str()), (123, "caller"));
    for refused in [uppercase, other_time, short, signed_digit, attach, discard] {
        assert_eq!(ForkRetryKey::of_reservation(&refused), None);
    }
}

#[test]
fn receipt_key_enforces_watermark_and_skew() {
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "k1".into() };
    assert!(check_receipt_admission(&key, 1_000, 30_000, 999).is_ok());
    assert_eq!(check_receipt_admission(&key, 1_000, 30_000, 1_000).unwrap_err().code.name, "rtdb.multi/receipt-expired");
    let ahead = check_receipt_admission(&key, 0, 500, 0).unwrap_err();
    assert_eq!((ahead.code.name, ahead.remedy()), ("rtdb.multi/receipt-skew", Some(rtdb_value::error::Remedy::KeyFromFuture)));
}

#[test]
fn member_role_carries_writer_key_only_on_node_and_checks_schema_eligibility() {
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let advertised = inventory.advertised();
    let current = rtdb_history::admission::AdmittedSchemas::default()
        .apply(rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap(), &inventory)
        .unwrap();
    let unknown = rtdb_history::admission::AdmittedSchemas::default()
        .apply(
            rtdb_history::admission::SchemaAdmitted::from_single("rtdb.test.Unknown", rtdb_value::schema::SchemaId([9; 32])),
            &{
                struct Unknown;
                impl rtdb_value::schema::Schema for Unknown {
                    const NAME: &'static str = "rtdb.test.Unknown";
                    const ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId([9; 32]);
                    fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
                    fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
                }
                let mut inv = rtdb_history::admission::SchemaInventory::default();
                inv.add::<Unknown>().unwrap();
                inv
            },
        )
        .unwrap();
    let node = MemberRecord {
        node: NodeId::new("n1"),
        instance: Uuid::from_u128(1),
        revision: None,
        zone: "z1".into(),
        role: MemberRole::Node {
            writer_key: [1; 32],
            addr: "[fd00::1]:1".into(),
            client: None,
            serves_cache: false,
            cache: Some("cache-1".into()),
            schemas: advertised.clone(),
            draining: false,
        },
        expires_at_millis: 100,
        utilization: 0.2,
        writer_append_capacity: Some(WriterAppendCapacity {
            appends_per_second: 500,
            valid_until_millis: 80,
            grouping: Some(WriterSubmitGrouping { submits_per_batch_milli: 2_500, valid_until_millis: 70 }),
        }),
        placement_load: Some(MemberPlacementLoad {
            sampled_at_millis: 60,
            appends: Some(DatabaseLoadCounts { total: 14, heaviest: vec![(Db(Uuid::from_u128(50)), 12)] }),
            reads: None,
        }),
        evidence: None,
    };
    let worker = MemberRecord {
        node: NodeId::new("w1"),
        instance: Uuid::from_u128(2),
        revision: None,
        zone: "z1".into(),
        role: MemberRole::Worker {
            addr: "[fd00::2]:1".into(),
            serves_cache: false,
            cache: None,
            schemas: advertised,
            draining: false,
        },
        expires_at_millis: 100,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    let control = MemberRecord {
        node: NodeId::new("c1"),
        instance: Uuid::from_u128(3),
        revision: None,
        zone: "z1".into(),
        role: MemberRole::Control { addr: "[fd00::3]:1".into() },
        expires_at_millis: 100,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    assert_eq!(node.writer_key(), Some([1; 32]));
    assert_eq!(worker.writer_key(), None);
    assert_eq!(control.writer_key(), None);
    assert_eq!(node.rank_id(), "cache-1");
    assert!(node.is_candidate(50, Some(&current)));
    assert!(!node.is_candidate(50, Some(&unknown)));
    assert!(worker.is_worker(50));
    assert!(!worker.is_candidate(50, None));

    let advert = node.advert();
    let lease = node.lease();
    assert_eq!(MemberRecord::joined(&advert, &lease), node);
    assert_eq!((lease.expires_at_millis, lease.utilization), (100, 0.2));
    assert_eq!(MemberRecord::joined(&worker.advert(), &worker.lease()), worker);
    assert_eq!(MemberRecord::joined(&control.advert(), &control.lease()), control);
}

#[test]
fn a_membership_summary_without_writer_capacity_decodes_the_lease_without_an_estimate() {
    let encoded = br#"{"format":2,"write":"00000000-0000-4000-8000-000000000001","value":{"version":1,"coverage":{"Enumerated":0},"through":0,"checkpoint":0,"log_floor":0,
        "updated_at_millis":100,"refresh_by_millis":150,
        "leases":[{"node":"n1","expires_at_millis":200,"utilization":0.2}]}}"#;
    let summary = ControlRecords::decode_summary(encoded).unwrap();
    assert_eq!(summary.leases[0].writer_append_capacity, None);
    assert_eq!(summary.leases[0].placement_load, None);
}

#[test]
fn a_membership_summary_with_only_append_capacity_decodes_without_grouping() {
    let encoded = br#"{"format":2,"write":"00000000-0000-4000-8000-000000000002","value":{"version":1,"coverage":{"Enumerated":0},"through":0,"checkpoint":0,"log_floor":0,
        "updated_at_millis":100,"refresh_by_millis":150,
        "leases":[{"node":"n1","expires_at_millis":200,"utilization":0.2,
            "writer_append_capacity":{"appends_per_second":500,"valid_until_millis":135}}]}}"#;
    let summary = ControlRecords::decode_summary(encoded).unwrap();
    assert_eq!(summary.leases[0].writer_append_capacity, Some(WriterAppendCapacity {
        appends_per_second: 500,
        valid_until_millis: 135,
        grouping: None,
    }));
}

#[tokio::test]
async fn member_lookup_and_summary_discovery_use_control_families_without_aliases() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p1");
    let node = NodeId::new("n1");
    let record = MemberRecord {
        node: node.clone(),
        instance: Uuid::from_u128(9),
        revision: None,
        zone: "z1".into(),
        role: MemberRole::Node {
            writer_key: [9; 32],
            addr: "[fd00::1]:7000".into(),
            client: None,
            serves_cache: false,
            cache: Some("cache-1".into()),
            schemas: Default::default(),
            draining: false,
        },
        expires_at_millis: 1_000,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    let key = records.member_key(&pool, &node).unwrap();
    records.members().create(&key, &record).await.unwrap();
    assert_eq!(records.read_member(&pool, &node).await.unwrap().map(|tagged| tagged.value), Some(record.clone()));
    let clock = rtdb_effects::system::monotonic();
    let until = ReadBefore::within(clock.as_ref(), crate::timing::ACT_TIMEOUT);
    assert_eq!(records.member_by_writer(&pool, [9; 32], || 500, until).await.unwrap(), Some(record.clone()));
    assert_eq!(records.member_by_writer(&pool, [9; 32], || 1_000, until).await.unwrap(), None);

    let summary = MembershipSummaryRecord {
        version: 1, coverage: CensusCoverage::Enumerated(0), through: 0, checkpoint: 0, log_floor: 0, updated_at_millis: 500, refresh_by_millis: 900,
        leases: vec![record.lease()],
    };
    records.put_membership_summary(&pool, None, &summary).await.unwrap().applied().unwrap();
    assert_eq!(records.membership_pools().await.unwrap(), vec![pool]);
    let other_format = rtdb_store::register::encode_envelope(1, &summary).unwrap();
    assert!(ControlRecords::decode_summary(&other_format).is_err());
}

#[tokio::test]
async fn a_membership_checkpoint_reads_back_from_its_shards_and_retires_below_its_floors() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p1");
    let adverts: Vec<MemberAdvert> = (0..40)
        .map(|index| MemberAdvert {
            node: NodeId::new(format!("n{index}")),
            instance: Uuid::from_u128(index),
            revision: None,
            zone: "z1".into(),
            role: MemberRole::Worker {
                addr: "[fd00::1]:7000".into(), serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
        })
        .collect();
    assert_eq!(records.read_membership_view(&pool, 0).await.unwrap(), Some(Vec::new()));
    assert_eq!(records.read_membership_view(&pool, 3).await.unwrap(), None);
    records.write_membership_view(&pool, 3, adverts.clone()).await.unwrap();
    records.write_membership_view(&pool, 3, adverts.clone()).await.unwrap();
    records.write_membership_view(&pool, 7, adverts[..10].to_vec()).await.unwrap();
    let mut read = records.read_membership_view(&pool, 3).await.unwrap().unwrap();
    read.sort_by(|a, b| a.instance.cmp(&b.instance));
    assert_eq!(read, adverts);

    for version in 1..=7 {
        let delta = MembershipDelta { version, changes: vec![MemberChange::Withdrawn(NodeId::new(format!("n{version}")))] };
        records.append_membership_delta(&pool, &delta).await.unwrap().applied().unwrap();
        assert_eq!(records.append_membership_delta(&pool, &delta).await.unwrap(), CasOutcome::Conflict);
    }
    let deltas = records.read_membership_deltas(&pool, 2, 7).await.unwrap().unwrap();
    assert_eq!(deltas.iter().map(|delta| delta.version).collect::<Vec<_>>(), vec![3, 4, 5, 6, 7]);

    records.retire_membership(&pool, 3, 7).await.unwrap();
    assert_eq!(records.read_membership_deltas(&pool, 2, 7).await.unwrap(), None);
    assert_eq!(records.read_membership_deltas(&pool, 3, 7).await.unwrap().unwrap().len(), 4);
    assert_eq!(records.read_membership_view(&pool, 3).await.unwrap(), None);
    assert_eq!(records.read_membership_view(&pool, 7).await.unwrap().unwrap().len(), 10);
}

#[tokio::test]
async fn listing_members_reads_every_record_beyond_one_batch_of_concurrent_reads() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p1");
    let count = 3 * MEMBER_READS + 1;
    for index in 0..count {
        let node = NodeId::new(format!("n{index}"));
        let record = MemberRecord {
            node: node.clone(),
            instance: Uuid::from_u128(index as u128),
            revision: None,
            zone: "z1".into(),
            role: MemberRole::Worker {
                addr: "[fd00::1]:7000".into(), serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
            expires_at_millis: 1_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        records.members().create(&records.member_key(&pool, &node).unwrap(), &record).await.unwrap();
    }
    let census = records.list_members(&pool, MemberCensusRequest::Enumerate(Vec::new()), rtdb_effects::system::monotonic().as_ref()).await.unwrap();
    assert!(census.coverage.is_complete());
    assert!(census.unresolved.is_empty());
    let listed: BTreeSet<_> = census.members.into_iter().map(|record| record.node).collect();
    assert_eq!(listed, (0..count).map(|index| NodeId::new(format!("n{index}"))).collect());
}

#[test]
fn a_later_name_page_progresses_while_earlier_point_reads_stall() {
    use rtdb_blob::{StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("membership-page-progress")
        .open_with_retirement(&StorageRoot::root()).unwrap();
    let records = ControlRecords::new(opened.registers.clone());
    let pool = Pool::new("membership");
    let last = 5 * MEMBER_PAGE_LIMIT.get();
    let node_at = |index: usize| NodeId::new(format!("member-{index:05}"));
    let healthy = records.member_key(&pool, &node_at(last)).unwrap();
    let qualified = opened.registers.qualify(&ObjectKey::new(healthy.as_str()).unwrap()).unwrap();
    let point_read = |detail, duration| CallRule {
        process: None,
        domain: "blob".into(),
        operation: Some("get_tagged".into()),
        detail,
        occurrence: Occurrence::Every,
        fault: CallFault::Delay(duration),
    };
    let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty()
        .with_call_rule(point_read(Some(qualified.to_string()), Duration::ZERO))
        .with_call_rule(point_read(None, crate::timing::ACT_TIMEOUT))).unwrap();

    effects.block_on(async {
        for index in 0..=last {
            let node = node_at(index);
            let key = records.member_key(&pool, &node).unwrap();
            let member = MemberRecord {
                node, instance: Uuid::nil(), revision: None, zone: "z".into(),
                role: MemberRole::Node {
                    writer_key: [if index == last { 9 } else { 1 }; 32],
                    addr: "[::1]:7000".into(), client: None, serves_cache: false, cache: None,
                    schemas: Default::default(), draining: false,
                },
                expires_at_millis: 100, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
            };
            records.members().create(&key, &member).await.unwrap().applied().unwrap();
        }
        let delayed = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
        let ports = effects.effects();
        let clock = ports.monotonic().as_ref();
        let until = ReadBefore::within(clock, crate::timing::ACT_TIMEOUT);
        assert_eq!(delayed.member_by_writer(&pool, [9; 32], || 0, until).await.unwrap().unwrap().node, node_at(last));
        let census = delayed.list_members(&pool, MemberCensusRequest::Enumerate(vec![NodeId::new("withdrawn")]), clock)
            .await.unwrap();
        assert_eq!(census.members.into_iter().map(|member| member.node).collect::<Vec<_>>(), [node_at(last)]);
        assert_eq!(census.coverage, CensusCoverage::Enumerated(last as u64 + 1));
    });
}

#[test]
fn a_complete_listing_does_not_withdraw_an_unresolved_previously_known_member() {
    use rtdb_blob::{StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("membership-known-point-read")
        .open_with_retirement(&StorageRoot::root()).unwrap();
    let pool = Pool::new("membership");
    let known = NodeId::new("retained");
    let records = ControlRecords::new(opened.registers.clone());
    let key = records.member_key(&pool, &known).unwrap();
    let qualified = opened.registers.qualify(&ObjectKey::new(key.as_str()).unwrap()).unwrap();
    let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
        process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
        detail: Some(qualified.to_string()), occurrence: Occurrence::Every,
        fault: CallFault::Delay(crate::timing::ACT_TIMEOUT),
    })).unwrap();

    effects.block_on(async {
        let request = || MemberCensusRequest::Enumerate(vec![known.clone()]);
        let unsettled = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
        let unresolved = unsettled.list_members(&pool, request(), effects.effects().monotonic().as_ref()).await.unwrap();
        assert_eq!(unresolved.coverage, CensusCoverage::Enumerated(1));
        assert_eq!(unresolved.unresolved, BTreeSet::from([known.clone()]));
        let settled = records.list_members(&pool, request(), effects.effects().monotonic().as_ref()).await.unwrap();
        assert!(settled.coverage.is_complete());
        assert!(settled.unresolved.is_empty());
    });
}

#[test]
fn a_listing_timeout_preserves_exact_withdrawal_evidence() {
    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("membership-withdrawal").open_with_retirement(&StorageRoot::root()).unwrap();
    let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
        process: None, domain: "blob".into(), operation: Some("list_children".into()), detail: None,
        occurrence: Occurrence::Every, fault: CallFault::Delay(crate::timing::ACT_TIMEOUT + Duration::from_secs(1)),
    })).unwrap();
    effects.block_on(async {
        let records = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
        let census = records.list_members(&Pool::new("membership"),
            MemberCensusRequest::Enumerate(vec![NodeId::new("withdrawn")]), effects.effects().monotonic().as_ref()).await.unwrap();
        assert_eq!(census.coverage, CensusCoverage::Incomplete);
        assert!(census.members.is_empty());
        assert!(census.unresolved.is_empty());
    });
}

#[test]
fn a_node_advertises_its_client_address_as_a_checked_member_endpoint() {
    let role = |client: Option<&str>| MemberRole::Node {
        writer_key: [1; 32], addr: "[fd00::1]:7000".into(), client: client.map(str::to_owned), serves_cache: false,
        cache: None, schemas: Default::default(), draining: false,
    };
    let record = |client| MemberRecord {
        node: NodeId::new("n1"), instance: Uuid::from_u128(1), revision: None, zone: "z1".into(), role: role(client),
        expires_at_millis: 100, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
    };
    assert_eq!(record(Some("[fd00::1]:6543")).client(), Some("[fd00::1]:6543"));
    assert_eq!(record(None).client(), None);
    role(Some("[fd00::1]:6543")).require_data_advertisement().unwrap();
    let refused = role(Some("10.0.0.1:6543")).require_data_advertisement().unwrap_err();
    assert_eq!(refused.code, rtdb_net::errors::MEMBER_IPV4);
    let advertised = record(Some("[fd00::1]:6543"));
    let decoded: MemberRecord = serde_json::from_slice(&serde_json::to_vec(&advertised).unwrap()).unwrap();
    assert_eq!(decoded, advertised);
}

#[test]
fn a_member_record_with_its_load_inside_the_role_is_refused() {
    let old = br#"{"format":2,"value":{}}"#;
    let error = rtdb_store::register::decode_envelope::<MemberRecord>(ControlFamily::Member.declaration().format(), old)
        .unwrap_err();
    assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
}

#[test]
fn a_receipt_from_before_history_label_removal_is_refused() {
    let old = br#"{"format":1,"value":{}}"#;
    let error = rtdb_store::register::decode_envelope::<ReceiptRecord>(ControlFamily::Receipt.declaration().format(), old)
        .unwrap_err();
    assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
}

#[tokio::test]
async fn due_report_record_and_typed_receipt_round_trip() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p1");
    let db = Db(Uuid::from_u128(42));

    let expiry = rtdb_writer::due::DuePurpose::RowExpiry { at_micros: 10 };
    let expiry_key = expiry.key();
    let cover = DueSet::from_iter([expiry]);
    let applied = records.apply_due_report(&Cell::new("c"), &pool, db, ReportPosition::cover(2), cover).await.unwrap();
    let ApplyReportOutcome::Applied { record, .. } = applied else { panic!("cover must apply") };
    assert_eq!(record.position, ReportPosition::cover(2));

    let exact = DueSet::empty();
    let applied = records.apply_due_report(&Cell::new("c"), &pool, db, ReportPosition::sealed(2, rtdb_value::coord::Lsn(5)), exact).await.unwrap();
    let ApplyReportOutcome::Applied { superseded, .. } = applied else { panic!("exact must apply") };
    assert_eq!(superseded, vec![expiry_key]);

    let rkey = ReceiptKey { issued_at_millis: 500, principal: "p".into(), key: "k".into() };
    let initial = ReceiptRecord { request_fingerprint: [3; 32], planned: Some(db), fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false, outcome: None, issued_at_millis: 500 };
    assert!(records.begin_receipt(&pool, &rkey, &initial).await.unwrap().is_ok());
    let outcome = LifecycleOutcome::Forked { child: db, parent: Db(Uuid::from_u128(1)), writer_epoch: 1, pool: pool.clone(), birth_bytes: vec![1] };
    assert!(outcome.admits_fork(db));
    assert!(!outcome.admits_fork(Db(Uuid::from_u128(db.0.as_u128() ^ 1))));
    let other = LifecycleOutcome::QuarantineCleared { database: db };
    assert!(!other.admits_fork(db));
    let finished = records.finish_receipt(&pool, &rkey, [3; 32], outcome.clone()).await.unwrap();
    assert!(matches!(finished, UpdateOutcome::Applied(Tagged { value, .. }) if value.outcome == Some(outcome)));
    assert!(matches!(records.advance_receipt_watermark(&pool, 500).await.unwrap(), UpdateOutcome::Applied(_)));
}

/// The first report created the row and its caller never got the answer, so it did not ask for the end. The repeat finds the
/// row that stands.
#[tokio::test]
async fn a_repeated_report_takes_back_the_row_of_an_ended_database() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let (cell, pool, db) = (Cell::new("c"), Pool::new("p1"), Db(Uuid::from_u128(42)));
    let key = records.due_report_key(&pool, db).unwrap();
    let position = ReportPosition::cover(2);
    records.due_reports().create(&key, &DueReportRecord { position, set: DueSet::empty() }).await.unwrap();
    let ended = format!(r#"{{"birth_key":{},"end":"dropped"}}"#, serde_json::to_string(&[7_u8; 32]).unwrap());
    records.record_end(&cell, db, &serde_json::from_str(&ended).unwrap()).await.unwrap();
    let repeated = records.apply_due_report(&cell, &pool, db, position, DueSet::empty()).await.unwrap();
    assert_eq!(repeated, ApplyReportOutcome::Ignored);
    assert!(records.due_reports().read(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn control_names_enforce_transitions_and_envelope_format() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p");
    let db1 = Db(Uuid::from_u128(1));
    let db2 = Db(Uuid::from_u128(2));
    let db3 = Db(Uuid::from_u128(3));

    let old_key = records.name_key(&pool, "old").unwrap();
    let bad_bytes = rtdb_store::register::encode_envelope(99, &NameRecord::bound(db2)).unwrap();
    records.store().create(old_key.as_str(), bad_bytes).await.unwrap();
    assert_eq!(records.name(&pool, "old").await.unwrap_err().code.name, "rtdb.directory/format-unsupported");

    assert!(records.put_name(&pool, "orders", None, &NameRecord::bound(db1)).await.unwrap().applied().is_some());
    assert_eq!(records.put_name(&pool, "orders", None, &NameRecord::bound(db1)).await.unwrap(), CasOutcome::Conflict);
    let bound = records.name(&pool, "orders").await.unwrap().unwrap();
    assert!(records.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db2 }).await.is_err());
    records.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db1 }).await.unwrap().applied().unwrap();
    let dropped = records.name(&pool, "orders").await.unwrap().unwrap();
    assert!(records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db1)).await.is_err());
    records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db2)).await.unwrap().applied().unwrap();
    assert_eq!(records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db3)).await.unwrap(), CasOutcome::Conflict);
}

#[tokio::test]
async fn control_census_fence_only_moves_forward_and_forgets() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("cell");
    let db = Db(Uuid::from_u128(1));
    assert_eq!(records.read_census_fence(&cell, db).await.unwrap(), None);
    assert_eq!(records.advance_census_fence(&cell, db, 500).await.unwrap(), 500);
    assert_eq!(records.advance_census_fence(&cell, db, 300).await.unwrap(), 500);
    assert_eq!(records.advance_census_fence(&cell, db, 900).await.unwrap(), 900);
    assert_eq!(rtdb_writer::CensusFenceReader::read(&records, &cell, db).await.unwrap(), Some(900));
    records.forget_census_fence(&cell, db).await.unwrap();
    assert_eq!(records.read_census_fence(&cell, db).await.unwrap(), None);
}

#[tokio::test]
async fn control_routes_claim_move_forget_and_refuse_wrong_format() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("c");
    let pool_a = Pool::new("a");
    let pool_b = Pool::new("b");
    let db1 = Db(Uuid::from_u128(1));

    records.claim_route(&cell, "orders", &pool_a, db1, true).await.unwrap();
    assert_eq!(records.claim_route(&cell, "orders", &pool_b, db1, false).await.unwrap_err().code.name, "rtdb/name-taken");
    let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap();
    assert_eq!((route.value.pool.clone(), route.value.database), (pool_a.clone(), db1));
    assert_eq!(route.value.generation, RouteGeneration::FIRST);

    records.put_name(&pool_b, "orders", None, &NameRecord::bound(db1)).await.unwrap();
    let moved = records.route_name_to(&cell, "orders", &pool_b, db1).await.unwrap();
    assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value, moved);
    assert_eq!(moved.pool, pool_b);
    assert_eq!(moved.generation, RouteGeneration(2), "a change of pool advances the route generation");
    assert_eq!(moved.incarnation, route.value.incarnation, "a move keeps the route's claim");

    records.forget_route(&cell, &pool_a, db1, route.value.stamp()).await.unwrap();
    assert!(records.read_named_route(&cell, "orders").await.unwrap().is_some(), "a stale stamp forgets nothing");
    records.forget_route(&cell, &pool_b, db1, moved.stamp()).await.unwrap();
    assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none());

    let legacy = Db(Uuid::from_u128(2));
    let old_key = records.route_key(&cell, legacy).unwrap();
    let old_bytes = br#"{"format":99,"value":{"pool":"a","tier":"standard"}}"#;
    records.store().create(old_key.as_str(), old_bytes.as_slice()).await.unwrap();
    assert_eq!(records.read_route(&cell, legacy).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
}

#[test]
fn a_deadline_only_drop_record_from_the_previous_format_is_refused() {
    assert!(serde_json::from_str::<DropRecord>(r#"{"unreadable_by_micros":10}"#).is_err());
}

#[test]
fn a_drop_record_without_its_scope_field_is_refused() {
    assert!(serde_json::from_str::<DropRecord>(
        r#"{"unreadable_by_micros":10,"origin":{"caller_label":[],"retry":null}}"#,
    ).is_err());
}

#[test]
fn a_drop_record_without_its_hold_decision_is_refused() {
    assert!(serde_json::from_str::<DropRecord>(
        r#"{"unreadable_by_micros":10,"origin":{"caller_label":[],"retry":null,"scope_epoch":null,"cascade_forks":false}}"#,
    ).is_err());
}

#[test]
fn a_hold_decision_drops_only_the_database_it_names() {
    let (dropped, other) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
    // The ledger that the decision was read from names neither, and is not judged.
    let ledger = HoldDecision::NoneStands { database: Db(Uuid::from_u128(3)), position: 7, fence_version: Some(Version(40)) };
    for decision in [ledger, HoldDecision::Released { statement: [3; 32], fence_version: Some(Version(40)) }, HoldDecision::TargetOnly] {
        let statement = HoldStatement { dropped, listed: dropped, restore: None, decision };
        assert_eq!(DropHolds::ordered(statement.clone(), dropped).unwrap(), DropHolds::Ordered(statement.clone()));
        for (scope_epoch, admitted) in [(None, false), (Some(0), false), (Some(3), true)] {
            let order = DropRecord {
                admitted_at_micros: None, unreadable_by_micros: 7, counters: Default::default(), origin: DropOrigin { scope_epoch, ..DropOrigin::default() },
                holds: DropHolds::Ordered(statement.clone()),
            };
            assert_eq!(order.require_writer().map_err(|refused| refused.code), if admitted { Ok(()) } else { Err(crate::errors::DROP_WRITER) });
        }
        DropRecord { admitted_at_micros: None, unreadable_by_micros: 7, counters: Default::default(), origin: DropOrigin::default(), holds: DropHolds::Unbound }.require_writer().unwrap();
        assert_eq!(DropHolds::ordered(statement, other).unwrap_err().code, crate::errors::DROP_STATEMENT);
    }
}

#[test]
fn a_drop_decision_names_the_exact_restore_or_reports_what_now_hides_the_head() {
    let dropped = Db(Uuid::from_u128(1));
    let mut other = [3; 32];
    other[31] = 4;
    for named in [None, Some([3; 32])] {
        let order = DropHolds::ordered(HoldStatement {
            dropped, listed: dropped, restore: named, decision: HoldDecision::TargetOnly,
        }, dropped).unwrap();
        for hidden in [None, Some([3; 32]), Some(other)] {
            let result = order.require_restore(dropped, hidden);
            if named == hidden {
                result.unwrap();
            } else {
                let refused = result.unwrap_err();
                assert_eq!(refused.code, crate::errors::DROP_RESTORE);
                assert_eq!(refused.remedy(), Some(rtdb_value::error::Remedy::HoldsOverRestore { restore: hidden }));
            }
        }
    }
    assert!(DropHolds::Unbound.require_restore(dropped, Some(other)).is_err());
}

#[test]
fn only_a_position_of_the_dropped_database_is_compared_with_its_fence() {
    let (dropped, ledger) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(3)));
    let told = |decision| HoldStatement { dropped, listed: dropped, restore: None, decision }.fence_told();
    let none = |database| HoldDecision::NoneStands { database, position: 7, fence_version: Some(Version(40)) };
    assert_eq!(told(none(ledger)), Some(FenceTold { fence: Some(Version(40)), read: None }), "the ledger counts its own positions");
    assert_eq!(told(none(dropped)), Some(FenceTold { fence: Some(Version(40)), read: Some(Version(7)) }));
    assert_eq!(told(HoldDecision::Released { statement: [3; 32], fence_version: None }), Some(FenceTold { fence: None, read: None }));
    assert_eq!(told(HoldDecision::TargetOnly), None);
    assert_eq!(told(HoldDecision::ParentEnd { database: ledger, position: 7 }), None);
    let silent = r#"{"released":{"statement":[3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3]}}"#;
    assert!(serde_json::from_str::<HoldDecision>(silent).is_err(), "a stored decision always says whether it was taken over a fence");
    let earlier = format!("{}{}", &silent[..silent.len() - 2], r#","fence":40}}"#);
    assert!(serde_json::from_str::<HoldDecision>(&earlier).is_err(), "the log position that an earlier build stored is not read as a version");
}

#[test]
fn a_drop_uses_the_same_checked_bound_as_an_erase() {
    let stamp = |at, duration| DropRecord::stamp(at, duration, DropOrigin::default(), DropHolds::Unbound);
    assert_eq!(stamp(31, Duration::from_nanos(1)).unwrap().unreadable_by_micros, 32);
    let legal = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND;
    let last = i64::MAX - i64::try_from(legal.as_micros()).unwrap();
    assert_eq!(stamp(last, legal).unwrap().unreadable_by_micros, i64::MAX);
    assert_eq!(stamp(last + 1, legal).unwrap_err().code, crate::errors::DROP_DEADLINE);
}

#[tokio::test]
async fn the_first_recorded_drop_stands() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("p");
    let db1 = Db(Uuid::from_u128(1));
    let db2 = Db(Uuid::from_u128(2));
    let first = DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 10,
        counters: Default::default(), origin: DropOrigin { caller_label: vec![0, 255], ..DropOrigin::default() },
        holds: DropHolds::ordered(HoldStatement {
            dropped: db1, listed: db1, restore: None, decision: HoldDecision::NoneStands { database: Db(Uuid::from_u128(3)), position: 7, fence_version: Some(Version(40)) },
        }, db1).unwrap(),
    };
    assert_eq!(records.record_drop(&pool, db1, &first).await.unwrap(), first);
    assert_eq!(
        records
            .record_drop(&pool, db1, &DropRecord { admitted_at_micros: None, unreadable_by_micros: 20, counters: Default::default(), origin: DropOrigin::default(), holds: crate::records::DropHolds::Unbound })
            .await
            .unwrap(),
        first
    );
    assert_eq!(records.dropped(&pool, db1).await.unwrap(), Some(first));
    assert_eq!(records.dropped(&pool, db2).await.unwrap(), None);
    records.forget_drop(&pool, db1).await.unwrap();
    assert_eq!(records.dropped(&pool, db1).await.unwrap(), None);
}

#[tokio::test]
async fn a_later_park_replaces_the_kept_seal_and_old_format_is_refused() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("cell");
    let db1 = Db(Uuid::from_u128(1));
    assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), None);
    let older = ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] };
    let newer = ParkedSeal::FenceBacked(rtdb_log::fence_backed::FenceBacked {
        writer_epoch: 2,
        checkpoint: vec![2],
    });
    for seal in [&older, &newer] {
        let put = records.keep_parked_seal(&cell, db1, seal).await.unwrap();
        assert!(matches!(put, CasOutcome::Applied(_)));
        assert_eq!(records.parked_seal(&cell, db1).await.unwrap().as_ref(), Some(seal));
    }
    assert_eq!(records.keep_parked_seal(&cell, db1, &older).await.unwrap(), CasOutcome::Conflict);
    assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), Some(newer));
    records.forget_parked_seal(&cell, db1).await.unwrap();
    assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), None);

    let key = records.parked_seal_key(&cell, db1).unwrap();
    records
        .store()
        .create(key.as_str(), br#"{"format":1,"value":{"sealed":[1]}}"#.as_slice())
        .await
        .unwrap();
    assert_eq!(records.parked_seal(&cell, db1).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
}

#[tokio::test]
async fn named_records_enforce_immutable_feed_key_formats_and_loss() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db1 = Db(Uuid::from_u128(1));
    let db2 = Db(Uuid::from_u128(2));

    records.create_named(&cell, db1, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap().applied().unwrap();
    assert_eq!(records.create_named(&cell, db1, &NamedRecord::new("other", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap(), CasOutcome::Conflict);
    let observed = records.named(&cell, db1).await.unwrap().unwrap();
    assert_eq!(observed.value.feed_key, db1.0.as_bytes());
    let mut other_feed = observed.value.clone();
    other_feed.feed_key = vec![3];
    assert_eq!(records.create_named(&cell, db1, &other_feed).await.unwrap(), CasOutcome::Conflict);

    let loss = LossRecord {
        successor: db2,
        surviving: Some(SurvivingCut { position: 7, time_micros: Some(70) }),
        stage: LossStage::Decided,
    };
    records.record_loss_cut(&cell, db1, loss.clone()).await.unwrap();
    records.record_loss_cut(&cell, db1, loss.clone()).await.unwrap();
    let conflicting = LossRecord { surviving: Some(SurvivingCut { position: 8, time_micros: None }), ..loss.clone() };
    assert_eq!(records.record_loss_cut(&cell, db1, conflicting).await.unwrap_err().code, crate::errors::LOSS_DURABLE);
    records.record_loss_cut(&cell, db1, LossRecord::decided(db2, None)).await.unwrap();
    let other = LossRecord::decided(Db(Uuid::from_u128(99)), None);
    assert_eq!(records.record_loss_cut(&cell, db1, other).await.unwrap_err().code, crate::errors::LOSS_DURABLE);
    assert_eq!(records.loss_record(&cell, db1).await.unwrap(), Some(loss));
    let after = records.named(&cell, db1).await.unwrap().unwrap();
    assert_eq!(after.tag, observed.tag);
    assert_eq!(after.value, observed.value);
    records.forget_named(&cell, db1).await.unwrap();
    assert_eq!(records.loss_record(&cell, db1).await.unwrap(), None);

    // Prior name-binding and fork-disposition envelopes cannot supply a tenant audience.
    for (ver, id) in [(3, 10u128), (5, 11), (6, 12), (9, 13), (10, 14)] {
        let key = records.named_key(&cell, Db(Uuid::from_u128(id))).unwrap();
        let raw = format!(r#"{{"format":{ver},"value":{{"name":"orders","feed_key":[1]}}}}"#);
        records.store().create(key.as_str(), raw.into_bytes()).await.unwrap();
        assert_eq!(records.named(&cell, Db(Uuid::from_u128(id))).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }
    let disp_key = records.fork_disposition_key(&pool, db2).unwrap();
    records.store().create(disp_key.as_str(), br#"{"format":2,"value":{"name":"orders","principals":["ada"]}}"#.as_slice()).await.unwrap();
    assert_eq!(records.fork_disposition(&pool, db2).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");

    let old = r#"{"state":"granted","principals":["ada"]}"#;
    assert!(serde_json::from_str::<TenantAccess>(old).is_err());
    let wire = r#"{"state":"restricted","identities":[{"kind":"local","realm":"c1","subject":"ada","incarnation":"01010101-0101-0101-0101-010101010101"}]}"#;
    assert!(serde_json::from_str::<TenantAccess>(r#"{"state":"restricted","identities":[{"kind":"local","realm":"c1","subject":"ada"}]}"#).is_err(),
        "an audience recorded by name alone does not decode");
    let tenant = serde_json::from_str::<TenantAccess>(wire).unwrap();
    assert_eq!(serde_json::to_string(&tenant).unwrap(), wire);
    let access = rtdb_database::serving::AttachmentAccess::from_birth(
        rtdb_domain::names::CellName::try_from("c1".to_owned()).unwrap(), tenant,
    );
    assert!(access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "ada", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "bea", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!access.admits(None));
    assert_eq!(serde_json::to_string(&TenantAccess::Hidden).unwrap(), r#"{"state":"hidden"}"#);
}

#[tokio::test]
async fn named_records_keep_the_first_birth_ordering() {
    use std::num::{NonZeroU32, NonZeroU64};
    use rtdb_typed::reservation::{ChargingLimits, DatabaseOrdering, StockLimit};

    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("c");
    let db = Db(Uuid::from_u128(1));
    let ordering = DatabaseOrdering::DedicatedFifo(ChargingLimits {
        attempt_lease_micros: NonZeroU64::MIN,
        stock: StockLimit { count: NonZeroU32::MIN, lease_micros: NonZeroU64::MIN },
    });
    let created = NamedRecord { ordering, ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) };
    records.create_named(&cell, db, &created).await.unwrap().applied().unwrap();
    let observed = records.named(&cell, db).await.unwrap().unwrap();
    let shared = NamedRecord { ordering: DatabaseOrdering::Shared, ..observed.value };
    assert_eq!(records.create_named(&cell, db, &shared).await.unwrap(), CasOutcome::Conflict);
    assert_eq!(records.named(&cell, db).await.unwrap().unwrap().value.ordering, ordering);
}

#[tokio::test]
async fn quarantine_keeps_first_incident_and_rejects_same_segment_reopen_or_old_format() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("cell");
    let db1 = Db(Uuid::from_u128(1));
    let db2 = Db(Uuid::from_u128(2));
    let incident = QuarantineRecord {
        genesis: vec![1],
        held: Some(vec![2]),
        sent: vec![3],
        status: QuarantineStatus::Pending,
    };
    records.require_clear_quarantine(&cell, db1).await.unwrap();
    records.record_quarantine(&cell, db1, &incident).await.unwrap();
    records
        .record_quarantine(&cell, db1, &QuarantineRecord { held: None, ..incident.clone() })
        .await
        .unwrap();
    assert_eq!(records.quarantine(&cell, db1).await.unwrap(), Some(incident.clone()));
    assert_eq!(
        records.require_clear_quarantine(&cell, db1).await.unwrap_err().code.name,
        rtdb_value::error::WRITER_QUARANTINED
    );
    records.require_clear_quarantine(&cell, db2).await.unwrap();

    // Accepting prevents re-opening the same segment genesis, while a new segment re-quarantines.
    let current = records.observe_quarantine(&cell, db1).await.unwrap().unwrap();
    let bound = QuarantineBound { through: 3, seal: vec![2] };
    let status = QuarantineStatus::Accepted { bound, successor: [4; 16] };
    let accepted = QuarantineRecord { status: status.clone(), ..current.value.clone() };
    records.quarantines().cas(Expected::held(&current.tag), &accepted).await.unwrap().applied().unwrap();
    records.record_quarantine(&cell, db1, &incident).await.unwrap();
    assert_eq!(records.quarantine(&cell, db1).await.unwrap().unwrap().status, status);
    records.require_clear_quarantine(&cell, db1).await.unwrap();
    records
        .record_quarantine(&cell, db1, &QuarantineRecord { genesis: vec![4], ..incident })
        .await
        .unwrap();
    assert_eq!(
        records.require_clear_quarantine(&cell, db1).await.unwrap_err().code.name,
        rtdb_value::error::WRITER_QUARANTINED
    );

    // Unknown format or missing status field fails closed.
    let bad_fmt = records.quarantine_key(&cell, Db(Uuid::from_u128(9))).unwrap();
    records.store().create(bad_fmt.as_str(), br#"{"format":0,"value":{"genesis":[1],"held":null,"sent":[2]}}"#.as_slice()).await.unwrap();
    assert_eq!(records.quarantine(&cell, Db(Uuid::from_u128(9))).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    let missing_status = records.quarantine_key(&cell, Db(Uuid::from_u128(10))).unwrap();
    records.store().create(missing_status.as_str(), br#"{"format":1,"write":"00000000-0000-4000-8000-000000000003","value":{"genesis":[1],"held":null,"sent":[2]}}"#.as_slice()).await.unwrap();
    assert_eq!(records.quarantine(&cell, Db(Uuid::from_u128(10))).await.unwrap_err().code.name, "rtdb.directory/codec");
}

#[tokio::test]
async fn delete_unfinished_receipt_keeps_receipt_finished_between_read_and_delete() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use bytes::Bytes;
    use rtdb_blob::{
        BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
        StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
    };

    /// A provider leaf that, once armed, finishes the receipt right after the first read of it observes it.
    struct FinishBetweenReadAndDeleteStore {
        inner: Arc<dyn BlobStore>,
        receipt_key: ObjectKey,
        finished_bytes: Bytes,
        armed: AtomicBool,
    }

    #[async_trait::async_trait]
    impl BlobStore for FinishBetweenReadAndDeleteStore {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
            let observed = self.inner.get_tagged(key, ctx).await?;
            if key == &self.receipt_key
                && let Some((_, ref tag)) = observed
                && self.armed.swap(false, Ordering::SeqCst)
            {
                let outcome = self.inner.replace(key, tag, self.finished_bytes.clone()).await?;
                assert!(matches!(outcome, ReplaceOutcome::Replaced(_)));
            }
            Ok(observed)
        }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let blob = MemoryBlobStore::new("ns-receipts");
    let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
    let seed = ControlRecords::new(plain.registers.clone());
    let pool = Pool::new("p1");
    let receipt_key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "k1".into() };
    let fingerprint = [0x42; 32];
    let initial = ReceiptRecord {
        request_fingerprint: fingerprint,
        planned: Some(Db(Uuid::from_u128(1))),
        fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: None,
        issued_at_millis: 1_000,
    };
    let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5, record: crate::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), crate::records::DropHolds::Unbound).unwrap() };
    let finished = ReceiptRecord { outcome: Some(winner.clone()), ..initial.clone() };
    let reg_key = seed.receipt_key(&pool, &receipt_key).unwrap();
    let finished_bytes = Bytes::from(
        rtdb_store::register::encode_envelope(ControlFamily::Receipt.declaration().format(), &finished).unwrap(),
    );
    assert!(seed.begin_receipt(&pool, &receipt_key, &initial).await.unwrap().is_ok());

    let receipt_at = plain.registers.qualify(&ObjectKey::new(reg_key.as_str()).unwrap()).unwrap();
    let (racing, _) = blob.open_decorated(&StorageRoot::root(), |inner| Arc::new(FinishBetweenReadAndDeleteStore {
        inner,
        receipt_key: receipt_at,
        finished_bytes,
        armed: AtomicBool::new(true),
    })).unwrap();
    let racing_records = ControlRecords::new(racing.registers);
    racing_records.delete_unfinished_receipt(&pool, &receipt_key, fingerprint).await.unwrap();

    let kept = seed.receipts().read(&reg_key).await.unwrap().expect("finished receipt must survive conditional delete");
    assert_eq!(kept.value.outcome, Some(winner));

    // When no concurrent finish raced, an unfinished receipt of the same fingerprint is removed.
    let clean_key = ReceiptKey { issued_at_millis: 1_001, principal: "alice".into(), key: "k2".into() };
    assert!(seed.begin_receipt(&pool, &clean_key, &initial).await.unwrap().is_ok());
    seed.delete_unfinished_receipt(&pool, &clean_key, fingerprint).await.unwrap();
    assert!(seed.receipts().read(&seed.receipt_key(&pool, &clean_key).unwrap()).await.unwrap().is_none());
}

#[test]
fn control_records_settle_lost_ack_creates_and_deletes_via_logkeeper_law() {
    use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
    };

    let faults = FaultPlan::empty()
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::LoseAck,
        })
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(1),
            fault: CallFault::LoseAck,
        })
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("delete_tagged".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::LoseAck,
        });
    let effects = DeterministicEffects::new(Seed(7), faults).unwrap();
    let (opened, _) = MemoryBlobStore::new("control-settle")
        .open_decorated(&StorageRoot::root(), |inner| {
            Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
        })
        .unwrap();
    let records = ControlRecords::on(RegisterStore::new(opened.registers));
    effects.block_on(async {
        let pool = Pool::new("p-settle");
        let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("d-settle");
        records.bind_pool_domain(&pool, &domain).await.unwrap();
        assert_eq!(records.pool_domain(&pool).await.unwrap().unwrap().domain, domain.domain);

        let receipt_key = ReceiptKey { issued_at_millis: 2_000, principal: "bob".into(), key: "r1".into() };
        let fingerprint = [0x99; 32];
        let record = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned: Some(Db(Uuid::from_u128(9))),
            fork_expires_at: None,
            drop_plan: None,
            loss_plan: None, brought_by: None, ordered_again: false,
            outcome: None,
            issued_at_millis: 2_000,
        };
        assert!(records.begin_receipt(&pool, &receipt_key, &record).await.unwrap().is_ok());
        records.delete_unfinished_receipt(&pool, &receipt_key, fingerprint).await.unwrap();
        assert!(records.receipts().read(&records.receipt_key(&pool, &receipt_key).unwrap()).await.unwrap().is_none());
    });
}

#[test]
fn pool_class_drop_and_principal_revocation_settle_lost_acks_via_prepared_write() {
    use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
    };

    let faults = FaultPlan::empty()
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::LoseAck,
        })
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(1),
            fault: CallFault::LoseAck,
        })
        .with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(2),
            fault: CallFault::LoseAck,
        });
    let effects = DeterministicEffects::new(Seed(11), faults).unwrap();
    let (opened, _) = MemoryBlobStore::new("control-settle-create-only")
        .open_decorated(&StorageRoot::root(), |inner| {
            Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
        })
        .unwrap();
    let records = ControlRecords::on(RegisterStore::new(opened.registers));
    effects.block_on(async {
        let pool = Pool::new("p-create");
        let class = PoolClass::parse("standard").unwrap();
        records.bind_pool_class(&pool, &class).await.unwrap();
        assert_eq!(records.pool_class(&pool).await.unwrap(), Some(class));

        let db = Db(Uuid::from_u128(42));
        let drop_record = DropRecord::stamp(1_000, Duration::from_secs(60), Default::default(), crate::records::DropHolds::Unbound).unwrap();
        let stood = records.record_drop(&pool, db, &drop_record).await.unwrap();
        assert_eq!(stood, drop_record);

        let cell = Cell::new("c-create");
        let principal = [0x77; 32];
        let revoked = records.revoke_principal(&cell, principal).await.unwrap();
        assert_eq!(revoked.principal(), principal);
        assert_eq!(revoked.cell(), cell.as_str());

        let later = DropRecord::stamp(2_000, Duration::from_secs(60), Default::default(), DropHolds::Unbound).unwrap();
        assert_eq!(records.record_drop(&pool, db, &later).await.unwrap(), drop_record);
        assert_eq!(records.dropped(&pool, db).await.unwrap(), Some(drop_record));
    });
}

#[test]
fn the_single_log_receipt_refuses_retired_restore_members() {
    for name in ["cut", "undone", "cause", "certificate"] {
        let mut stored = serde_json::to_value(one_log_receipt()).unwrap();
        stored.as_object_mut().unwrap().insert(name.into(), serde_json::Value::Null);
        assert!(serde_json::from_value::<RestoreReceipt>(stored).is_err());
    }
}

#[test]
fn the_loss_record_refuses_a_retired_certificate() {
    let record = br#"{"successor":"00000000-0000-0000-0000-000000000008","surviving":{"position":7},"stage":"decided","certificate":{"version":7}}"#;
    let error = serde_json::from_slice::<LossRecord>(record).unwrap_err();
    assert!(error.is_data());
}

#[test]
fn a_birth_record_states_its_class_and_never_decodes_without_one() {
    for lineage_policy in [LineagePolicy::Mutable, LineagePolicy::Immutable] {
        let mut record = serde_json::to_value(NamedRecord { lineage_policy, ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) }).unwrap();
        assert_eq!(serde_json::from_value::<NamedRecord>(record.clone()).unwrap().lineage_policy, lineage_policy);
        assert!(record.as_object_mut().unwrap().remove("lineage_policy").is_some());
        assert!(serde_json::from_value::<NamedRecord>(record).is_err());
    }
}

#[tokio::test]
async fn a_cells_named_census_lists_its_cell_pool_catalog_root_beside_installation_databases() {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("source");
    let catalog_root = Db(Uuid::from_u128(0x0c));
    let installation = Db(Uuid::from_u128(0x01));
    let ledger = Db(Uuid::from_u128(0x0a));
    for db in [catalog_root, installation] {
        assert!(matches!(records.create_named(&cell, db, &NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()))).await.unwrap(), CasOutcome::Applied(_)));
    }
    let ledger_birth = NamedRecord { lineage_policy: LineagePolicy::Immutable, ..NamedRecord::at_birth(Some("journal".into()), Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())) };
    assert!(matches!(records.create_named(&cell, ledger, &ledger_birth).await.unwrap(), CasOutcome::Applied(_)));
    let elsewhere = Cell::new("partner");
    records.create_named(&elsewhere, Db(Uuid::from_u128(0x02)), &NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()))).await.unwrap();

    assert_eq!(records.named_databases(&cell).await.unwrap(), vec![installation, ledger, catalog_root]);
    assert_eq!(records.lineage_policy(&cell, installation).await.unwrap(), LineagePolicy::Mutable);
    assert_eq!(records.lineage_policy(&cell, ledger).await.unwrap(), LineagePolicy::Immutable);
    let unrecorded = records.lineage_policy(&cell, Db(Uuid::from_u128(0x02))).await.unwrap_err();
    assert_eq!(unrecorded.code, crate::errors::LINEAGE_POLICY_UNRECORDED);
    records.require_rebuildable(&cell, installation).await.unwrap();
    records.refuse_immutable_rebuild(&cell, installation).await.unwrap();
    assert_eq!(records.require_rebuildable(&cell, ledger).await.unwrap_err().code, crate::errors::IMMUTABLE_LINEAGE);
    assert_eq!(records.refuse_immutable_rebuild(&cell, ledger).await.unwrap_err().code, crate::errors::IMMUTABLE_LINEAGE);
    let unborn = Db(Uuid::from_u128(0x02));
    assert_eq!(records.require_rebuildable(&cell, unborn).await.unwrap_err().code, crate::errors::LINEAGE_POLICY_UNRECORDED);
    records.refuse_immutable_rebuild(&cell, unborn).await.unwrap();
    assert_eq!(records.named_databases(&Cell::new("empty")).await.unwrap(), Vec::<Db>::new());
}

#[tokio::test]
async fn reservation_limits_require_a_routed_dedicated_birth_and_preserve_its_ceilings() {
    use rtdb_typed::reservation::{ChargingLimits, StockLimit, DatabaseOrdering};
    use rtdb_writer::ReservationLimitsReader;
    let records = ControlRecords::on(RegisterStore::in_memory());
    let cell = Cell::new("one");
    let db = Db(Uuid::from_u128(12));
    let pool = Pool::new("orders");
    let mut birth = NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
    let policy = |count| ChargingLimits {
        attempt_lease_micros: 10.try_into().unwrap(),
        stock: StockLimit { count: std::num::NonZeroU32::new(count).unwrap(), lease_micros: 100.try_into().unwrap() },
    };
    birth.ordering = DatabaseOrdering::DedicatedFifo(policy(3));
    records.create_named(&cell, db, &birth).await.unwrap();
    assert!(records.set_reservation_limits(&cell, db, 0, None).await.is_err());
    records.publish_unnamed_route(&cell, &pool, db).await.unwrap();
    assert_eq!(records.read(&cell, db).await.unwrap(), Some(policy(3)));
    assert!(records.set_reservation_limits(&cell, db, 0, Some(policy(4))).await.is_err());
    let recorded = records.set_reservation_limits(&cell, db, 0, Some(policy(2))).await.unwrap();
    assert!(matches!(recorded, ReservationLimitEdit::Recorded(_)));
    assert_eq!(records.set_reservation_limits(&cell, db, 0, Some(policy(2))).await.unwrap(), recorded);
    let mut shorter_attempt = policy(2);
    shorter_attempt.attempt_lease_micros = 9.try_into().unwrap();
    let mut shorter_stock = policy(2);
    shorter_stock.stock.lease_micros = 99.try_into().unwrap();
    for changed in [policy(1), shorter_attempt, shorter_stock] {
        let conflict = records.set_reservation_limits(&cell, db, 0, Some(changed)).await.unwrap();
        assert!(matches!(conflict, ReservationLimitEdit::Conflict(Some(held)) if held.limits == Some(policy(2))));
    }
    assert_eq!(records.read(&cell, db).await.unwrap(), Some(policy(2)));
    assert!(matches!(records.set_reservation_limits(&cell, db, 0, None).await.unwrap(), ReservationLimitEdit::Conflict(_)));
    let disabled = records.set_reservation_limits(&cell, db, 1, None).await.unwrap();
    assert_eq!(records.set_reservation_limits(&cell, db, 1, None).await.unwrap(), disabled);
    assert_eq!(records.read(&cell, db).await.unwrap(), None);
    assert_eq!(records.named(&cell, db).await.unwrap().unwrap().value.ordering, birth.ordering);
    let shared = Db(Uuid::from_u128(13));
    assert!(records.read(&cell, shared).await.is_err());
    records.create_named(&cell, shared, &NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()))).await.unwrap();
    records.publish_unnamed_route(&cell, &pool, shared).await.unwrap();
    assert_eq!(records.read(&cell, shared).await.unwrap(), None);
    assert!(records.set_reservation_limits(&cell, shared, 0, Some(policy(1))).await.is_err());
}
