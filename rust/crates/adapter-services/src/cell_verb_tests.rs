use bytes::Bytes;
use prost::Message as _;
use crate::cell::heads::route::{refused, test_fixtures::{
    Fixture, configured_reader, footprint_reader, query, reader, route_feed_roles,
}};
use crate::protocol::{decode::{cell::{DecodedRestoreChain, DecodedSealsAfter}, data::{DecodedSealedChanges}}, proto::{self, Empty, Reason}};
use rtdb_auth::{AuthConfig, Authenticator};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_frame_evidence::{certificate::Invalid, frame_header::{FrameCoordinates, RestoredControlFields}};
use rtdb_history::lineage::Birth;
use rtdb_store::register::Cell;
use rtdb_trust::rights::{Right, RightSet};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use uuid::Uuid;

#[tokio::test]
async fn floor_access_grants_no_heads_or_sealed_changes() {
    use rtdb_cell_registers::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_auth::token::{DatabaseToken, DatabaseClaims};
    use rtdb_trust::acl::{Coverage};
    use rtdb_trust::{
        rights::{Right, RightSet}
    };
    use rtdb_domain::names::{CellName};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(store.clone()));
    let allowed = fixture.bind("orders", 1).await;
    let denied = fixture.bind("other", 2).await;
    for db in [allowed, denied] {
        fixture.born(db).await;
    }
    let birth_key = rtdb_domain::feed_key::at_birth(&[], allowed.0);
    let coverage = Coverage::Database { id: *allowed.0.as_bytes(), birth_key };
    let rights = RightSet::only(Right::ReadFootprint);
    let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    roots.genesis(&rtdb_trust::access::AssignmentRoot::new(PublicKey::from_spki(key.spki()).unwrap())).await.unwrap();
    let (roots, wall) = fixture.watch_authority();
    roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = DatabaseClaims {
        pool_ceiling: rtdb_trust::acl::PoolCeiling::CellWide,
        cell: cell.clone(),
        issued_at: rtdb_value::timestamp::Timestamp(now.0),
        subject_key: KeyDigest::from([7; 32]),
        coverage: coverage.clone(),
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + 30_000_000),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = DatabaseToken::from_signed(signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let raw = chain.encode_cbor();
    assert!(auth.admit_test_token(&raw, rtdb_crypto::ConnectionProof::Anonymous, rtdb_auth::TokenSubject::KeyOnly, roots, wall_now).is_err());
    assert!(auth.admit_test_token(&raw, rtdb_crypto::ConnectionProof::Keyed([8; 32]), rtdb_auth::TokenSubject::KeyOnly, roots, wall_now).is_err());
    let principal = auth.admit_test_token(&raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::TokenSubject::KeyOnly, roots, wall_now).unwrap();
    assert!(principal.authorize_whole("orders", Right::Read).is_err());
    let route = fixture.heads.clone();
    let bound = route.bind(principal.clone(), None);
    let table = proto::Table { schema: "app".into(), name: "orders".into() };
    let (heads_reply, checked) = bound.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(allowed.0.into_bytes()).into()])).await.into_parts();
    assert!(checked.is_none());
    assert!(matches!(
        heads_reply[0].head.as_ref(),
        Some(proto::head_evidence::Head::Refusal(proto::Refusal { evidence: Some(proto::refusal::Evidence::Unauthorized(_)), .. }))
    ));
    let open = proto::ChangesOpen { database_id: query(allowed).database_id, limit_groups: 10, ..Default::default() };
    let range = proto::SealedRange {
        interests: vec![proto::Interest { id: Some(1), target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table), ..Default::default() })) }],
        until: Some(proto::sealed_range::Until::Terminal(proto::Empty {})), ..Default::default()
    };
    assert!(matches!(bound.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await, Err(Reason::Unauthorized(_))));
    let read_only = DatabaseClaims { rights: RightSet::only(Right::Read), ..leaf };
    let signed = Signed::sign(&read_only, key.signer().as_ref()).unwrap();
    let raw = DatabaseToken::from_signed(signed).unwrap().encode_cbor();
    let configured = footprint_reader(&["orders"]).await;
    let beside = auth.admit_test_token(
        &raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::TokenSubject::Account(configured.proved_account().unwrap()), roots, wall_now,
    ).unwrap();
    for denied_principal in [beside] {
        let denied = route.bind(denied_principal, None);
        let id = DatabaseId(allowed.0.into_bytes());
        assert_eq!(denied.retained_floor(id).await.err(), Some(Reason::Unauthorized(Default::default())));
        assert_eq!(denied.restorable_floors(id).await.err(), Some(Reason::Unauthorized(Default::default())));
    }
    let backend = route.bind(principal, None);
    assert_eq!(backend.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(allowed.0.into_bytes()).into()])).await.into_parts().0[0].head, Some(refused(Reason::Unauthorized(Default::default()))));
}


#[tokio::test]
async fn sealed_changes_refuses_writer_epoch_unauthorized_and_unattached_reader() {
    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let open = proto::ChangesOpen {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), after: 0, limit_groups: 10, ..Default::default()
    };
    let range = proto::SealedRange {
        until: Some(proto::sealed_range::Until::of(None)),
        interests: vec![proto::Interest {
            id: Some(1),
            target: Some(proto::interest::Target::Selection(proto::Selection {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                partition_in: vec![Bytes::from_static(b"home")],
                ..Default::default()
            })),
        }],
        ..Default::default()
    };

    let bound_epoch = fixture.heads.bind(reader(&["sealed"]).await, Some(1));
    assert_eq!(bound_epoch.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(Reason::Forbidden(Empty {})));

    let wrong_grant = fixture.heads.bind(reader(&["other"]).await, None);
    assert_eq!(wrong_grant.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(crate::protocol::gone(proto::refusal::GoneCause::Unspecified)));

    let public = configured_reader(&["sealed"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await;
    let public = fixture.heads.bind(public, None);
    let restricted = Reason::Unsupported(proto::Unsupported { feature: rtdb_trust::principal::ROW_VISIBILITY.into() });
    assert_eq!(public.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(restricted.clone()));
    let unrestricted = fixture.heads.bind(reader(&["sealed"]).await, None);
    assert_eq!(unrestricted.sealed_changes(DecodedSealedChanges::page(&open, &range).unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));
    let Some(proto::interest::Target::Selection(selection)) = &range.interests[0].target else { unreachable!() };
    let every_place = proto::SealedRange {
        interests: vec![proto::Interest {
            id: Some(1),
            target: Some(proto::interest::Target::Selection(proto::Selection { partition_in: Vec::new(), ..selection.clone() })),
        }],
        ..range.clone()
    };
    assert_eq!(public.sealed_changes(DecodedSealedChanges::page(&open, &every_place).unwrap()).await.err(), Some(restricted));
    assert_eq!(unrestricted.sealed_changes(DecodedSealedChanges::page(&open, &every_place).unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));

    let bad_id = proto::ChangesOpen { database_id: Bytes::from_static(b"short"), ..open };
    let status = DecodedSealedChanges::page(&bad_id, &range).err().unwrap();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn head_evidence_exposes_last_restore_and_seals_after_refuses_undone_intervals() {
    use proto::seals_after_request::Start;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 41).await;
    let mut writer = fixture.write(db).await;
    writer.commit_through(3).await;
    let fourth = writer.commit(4).await;
    writer.commit(5).await;
    let first_restore = writer.restore(RestoredControlFields {
        marker_position: Lsn(6), marker_version: Version(6), cap_position: Version(3), cap_time_micros: Some(3),
        previous_marker: None, restore_time_micros: Some(502),
    }, [0xa1; 32], b"first restore plaintext").await;
    writer.archive().await;
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let id = query(db).database_id;

    let named_query = proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) };
    let request = proto::HeadsRequest { databases: vec![named_query], writer_epoch: None, challenge: None };
    let asked = || crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap();
    let generation = |head: &proto::HeadEvidence| {
        u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap())
    };

    // Before any restore, HeadEvidence.last_restore is absent.
    let before_heads = route.heads(asked()).await.into_parts().0;
    assert!(before_heads[0].last_restore.is_none());
    assert_eq!(generation(&before_heads[0]), 1 << 64);
    crate::verbs::directory::head_evidence(&request, &before_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();

    // Record the first restore: marker 6, cap 3, so the versions 4 and 5 are undone.
    writer.record_restore(first_restore).await;

    let after_first_heads = route.heads(asked()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &after_first_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_first_heads[0]), (1 << 64) | 6);
    let observed_restore = after_first_heads[0].last_restore.as_ref().expect("last_restore present after restore");
    let cut = |position, time_micros| proto::Cut { database_id: id.clone(), position: Some(position), time_micros };
    assert_eq!(observed_restore.marker, Some(cut(6, Some(3))));
    assert_eq!(observed_restore.cap, Some(cut(3, Some(3))));
    assert!(observed_restore.sealed.is_some());
    assert!(observed_restore.frame.is_some());
    assert!(observed_restore.opening.is_some());

    let seals = |start: Start, through| DecodedSealsAfter::try_from(proto::SealsAfterRequest {
        database_id: id.clone(), start: Some(start), through: Some(cut(through, None)), writer_epoch: None,
    }).unwrap();
    let from_birth = || Start::Genesis(proto::GenesisStart::default());
    let undone = |marker, cap: u64| Err(Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(cut(marker, Some(cap as i64))), cap: Some(cut(cap, Some(cap as i64))),
    }));
    assert_eq!(route.seals_after(seals(from_birth(), 3)).await.unwrap().entries.len(), 3, "positions at or below cap stay readable");
    assert_eq!(route.seals_after(seals(from_birth(), 5)).await, undone(6, 3), "the page ends inside the undone interval");
    let (behind_fourth, _) = crate::protocol::seal_evidence::test_log::shown(&fourth, 4);
    assert_eq!(route.seals_after(seals(Start::After(behind_fourth), 6)).await, undone(6, 3), "the page starts inside it");

    // A second restore at 8 with cap 2 undoes the first one.
    writer.commit(7).await;
    let second_restore = writer.restore(RestoredControlFields {
        marker_position: Lsn(8), marker_version: Version(8), cap_position: Version(2), cap_time_micros: Some(2),
        previous_marker: Some(Version(6)), restore_time_micros: Some(505),
    }, [0xa2; 32], b"second restore plaintext").await;
    writer.record_restore(second_restore).await;

    let after_second_heads = route.heads(asked()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &after_second_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_second_heads[0]), (1 << 64) | 8);
    let observed_second = after_second_heads[0].last_restore.as_ref().expect("last_restore updated");
    assert_eq!(observed_second.marker, Some(cut(8, Some(2))));
    assert_eq!(observed_second.cap, Some(cut(2, Some(2))));

    for inside in [3, 6] {
        assert_eq!(route.seals_after(seals(from_birth(), inside)).await, undone(8, 2), "{inside} was readable before");
    }
    assert_eq!(route.seals_after(seals(from_birth(), 2)).await.unwrap().entries.len(), 2);
}

#[tokio::test]
async fn two_restore_chain_verifies_back_to_birth_or_floor_and_rejects_tampering() {
    use proto::restore_chain_page::End;

    let registers = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(DueStore::new(registers.clone()));
    let db = fixture.create("orders", 43).await;
    let mut writer = fixture.write(db).await;
    writer.commit_through(4).await;
    let first_fields = RestoredControlFields {
        marker_position: Lsn(5), marker_version: Version(5), cap_position: Version(3), cap_time_micros: Some(3),
        previous_marker: None, restore_time_micros: Some(502),
    };
    let first = writer.restore(first_fields, [0xc1; 32], b"kept_name=secret-first-fork;row=tenant-secret-1").await;
    writer.commit_through(7).await;
    let second_record_salt = [0xc2; 32];
    let second_fields = RestoredControlFields {
        marker_position: Lsn(8), marker_version: Version(8), cap_position: Version(2), cap_time_micros: Some(2),
        previous_marker: Some(Version(5)), restore_time_micros: Some(505),
    };
    let second = writer.restore(second_fields, second_record_salt, b"kept_name=secret-second-fork;row=tenant-secret-2").await;
    writer.record_restore(first).await;
    writer.record_restore(second).await;
    writer.archive().await;

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);

    assert_eq!(
        denied.restore_chain(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }.try_into().unwrap()).await,
        Err(crate::protocol::gone(proto::refusal::GoneCause::Unspecified)),
    );
    let bad_marker = proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(0), writer_epoch: None };
    let status = crate::verbs::restore_chain(&route, bad_marker).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // HeadEvidence.last_restore carries the authenticated opening of the newest restore and never leaks record salt or plaintext.
    let heads = route.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None, challenge: None }, &heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let last_restore = heads[0].last_restore.as_ref().unwrap();
    let (verified_head_restore, _) = crate::protocol::seal_evidence::verify_restored_opening(
        &id, last_restore.sealed.as_ref().unwrap(), last_restore.frame.as_ref().unwrap(), last_restore.opening.as_ref().unwrap(),
        &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_head_restore, second_fields);
    let opening_bytes = last_restore.opening.as_ref().unwrap().encode_to_vec();
    assert!(!opening_bytes.windows(32).any(|w| w == second_record_salt));
    assert!(!opening_bytes.windows(b"secret-second-fork".len()).any(|w| w == b"secret-second-fork"));
    assert_ne!(last_restore.opening.as_ref().unwrap().salt.as_ref(), second_record_salt.as_slice());

    // restore_chain returns both openings back to End::Birth and verifies end to end.
    let full_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }).unwrap();
    let page = route.restore_chain(full_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(full_req, &page, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.end, Some(End::Birth(Empty {})));
    let (verified_chain, end) = crate::protocol::seal_evidence::verify_restore_chain_page(
        &id,
        crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
        &page,
        &rtdb_frame_evidence::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_chain, vec![second_fields, first_fields]);
    assert_eq!(end, crate::protocol::seal_evidence::VerifiedChainEnd::Birth);

    // Starting at the earlier marker returns the remaining tail back to End::Birth.
    let tail_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(5), writer_epoch: None }).unwrap();
    let tail = route.restore_chain(tail_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(tail_req, &tail, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.end, Some(End::Birth(Empty {})));
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromMarker(5),
            &tail,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Ok((vec![first_fields], crate::protocol::seal_evidence::VerifiedChainEnd::Birth)),
    );
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &tail,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Err(Invalid::Downgrade.anomaly()),
    );

    // A grant over the database hears the same head and the same chain, from the head and from a marker. One over another
    // database hears nothing.
    let issue = route_feed_roles(&fixture, registers).await;
    let over = |id: Uuid| issue(
        rtdb_auth::Coverage::Database { id: id.into_bytes(), birth_key: rtdb_domain::feed_key::at_birth(&[], id) },
        RightSet::only(Right::Read),
    );
    let capable = fixture.heads.clone().bind(over(db.0), None);
    let told = capable.heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(vec![DatabaseId(db.0.into_bytes()).into()])).await.into_parts().0;
    assert_eq!(told, heads);
    assert_eq!(capable.restore_chain(full_req).await, Ok(page.clone()));
    assert_eq!(capable.restore_chain(tail_req).await, Ok(tail.clone()));
    let foreign = fixture.heads.clone().bind(over(Uuid::from_u128(44)), None);
    assert_eq!(foreign.restore_chain(full_req).await, Err(Reason::Unauthorized(Default::default())));

    let mut after_birth = page.clone();
    after_birth.entries.push(page.entries[1].clone());
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &after_birth,
            &rtdb_frame_evidence::frame_facts::AlignedFacts,
        ),
        Err(Invalid::Downgrade.anomaly()),
    );
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &after_birth, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // Tampering previous_marker or appending an extra byte to plaintext fails verification.
    let mut tampered_prev = page.clone();
    tampered_prev.entries[0].opening.as_mut().unwrap().previous_marker = Some(4);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_prev.entries[0], &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_prev, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    let mut tampered_plaintext = page.clone();
    let mut extra = tampered_plaintext.entries[0].opening.as_ref().unwrap().plaintext.to_vec();
    extra.push(0);
    tampered_plaintext.entries[0].opening.as_mut().unwrap().plaintext = Bytes::from(extra);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_plaintext.entries[0], &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_plaintext, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // A chain skipping a link or omitting `end` fails verification.
    let mut skipped_link = page.clone();
    skipped_link.entries.pop();
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &skipped_link, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    let mut missing_end = page.clone();
    missing_end.end = None;
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &missing_end, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    // Raising the restorable floor above marker 5 ends the chain with typed End::Floor carrying authenticated floor evidence.
    writer.raise_floor(Lsn(7), 7).await;
    let floored_page = route.restore_chain(full_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(full_req, &floored_page, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(floored_page.entries.len(), 1);
    let Some(End::Floor(floor)) = &floored_page.end else {
        panic!("expected typed End::Floor, got {:?}", floored_page.end);
    };
    assert_eq!(floor.cut.as_ref().and_then(|cut| cut.position), Some(7));
    assert!(floor.evidence.is_some());

    // An evidence-less End::Floor is refused.
    let mut no_evidence_floor = floored_page.clone();
    let Some(End::Floor(bad_floor)) = no_evidence_floor.end.as_mut() else { unreachable!() };
    bad_floor.evidence = None;
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &no_evidence_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());

    let mut tampered_heads = heads.clone();
    tampered_heads[0].last_restore.as_mut().unwrap().opening.as_mut().unwrap().previous_marker = None;
    assert!(crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None, challenge: None }, &tampered_heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
}

#[tokio::test]
async fn retained_floor_answers_the_live_floor_and_pending_collection() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 45).await;
    let mut writer = fixture.write(db).await;
    writer.commit(5).await;
    writer.archive().await;
    writer.raise_floor(Lsn(2), 5).await;

    let id = query(db).database_id;
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.retained_floor(DatabaseId::from_slice(&id).unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let (reply, checked) = crate::verbs::retained_floor(&route, proto::RetainedFloorRequest { database_id: id.clone(), lineage_challenge: None })
        .await.unwrap().into_parts();
    assert!(checked.is_some());
    assert_eq!(reply.database_id, id);
    let Some(proto::retained_floor_reply::Outcome::Retained(retained)) = reply.outcome else { panic!("expected retained floor") };
    assert_eq!(retained.floor, Some(proto::Cut { database_id: id, position: Some(2), time_micros: Some(5) }));
    assert_eq!(retained.collected_before, 0);
    assert!(retained.seal.is_empty());
}

#[tokio::test]
async fn restorable_floors_key_every_incarnation_of_the_restore_chain_and_are_lowered_by_a_promotable_fork() {
    use proto::incarnation::Opened;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 43).await;
    // Every version lies one above its position, so a floor that names one for the other shows.
    let mut writer = fixture.write_born(db, FrameCoordinates::aligned(1), |writer_epoch| Birth::Created {
        database: db.0.into(), writer_epoch, terms: crate::protocol::seal_evidence::test_log::terms(),
    }).await;
    writer.commit_through(3).await;
    let first = writer.restore(RestoredControlFields {
        marker_position: Lsn(4), marker_version: Version(5), cap_position: Version(4), cap_time_micros: Some(4),
        previous_marker: None, restore_time_micros: Some(504),
    }, [0xd1; 32], b"first").await;
    writer.commit_through(6).await;
    let second = writer.restore(RestoredControlFields {
        marker_position: Lsn(7), marker_version: Version(8), cap_position: Version(3), cap_time_micros: Some(3),
        previous_marker: Some(Version(5)), restore_time_micros: Some(505),
    }, [0xd2; 32], b"second").await;
    writer.record_restore(first).await;
    writer.record_restore(second).await;
    writer.archive().await;

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
    let request = proto::HeadsRequest {
        databases: vec![proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) }],
        writer_epoch: None,
        challenge: None,
    };
    let heads = route.heads(crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap()).await.into_parts().0;
    crate::verbs::directory::head_evidence(&request, &heads, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let head = &heads[0];
    let generation = u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap());
    assert_eq!(generation as u64, 7);
    let marker = head.last_restore.as_ref().unwrap();
    assert_eq!(marker.marker.as_ref().unwrap().position.unwrap(), 7);
    assert_eq!(marker.opening.as_ref().unwrap().marker_version, Some(8));

    let chain_request = crate::protocol::decode::cell::DecodedRestoreChain::try_from(
        proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None },
    ).unwrap();
    let chain = route.restore_chain(chain_request).await.unwrap();
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let chain_markers = |page: &proto::RestoreChainPage| page.entries.iter().map(|entry| {
        let opening = entry.opening.as_ref().unwrap();
        (opening.marker_position, opening.marker_version.unwrap())
    }).collect::<Vec<_>>();
    assert_eq!(chain_markers(&chain), vec![(7, 8), (4, 5)]);
    let seals_request = |through| proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(proto::seals_after_request::Start::Genesis(proto::GenesisStart::default())),
        through: Some(proto::Cut { database_id: id.clone(), position: Some(through), time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(seals_request(7).try_into().unwrap()).await.unwrap().entries.len(), 7);
    let Err(Reason::Undone(undone)) = route.seals_after(seals_request(6).try_into().unwrap()).await else {
        panic!("LSN 6 has version 7 inside the undone interval");
    };
    assert_eq!(undone.restored_marker.unwrap().position.unwrap(), 8);
    assert_eq!(undone.cap.unwrap().position.unwrap(), 3);

    let cut = |position: u64| Some(proto::Cut { database_id: id.clone(), position: Some(position), time_micros: Some(position as i64) });
    let restored_at = |marker| Some(proto::Incarnation { opened: Some(Opened::RestoredAt(marker)) });
    let birth = Some(proto::Incarnation { opened: Some(Opened::Birth(Empty {})) });
    let retired = |marker, marker_version, cap: u64| Some(proto::Retirement { marker, marker_version: Some(marker_version), cap: cut(cap) });
    let keyed = |floors: &proto::RestorableFloors| floors.incarnations.iter()
        .map(|entry| (entry.incarnation.clone(), entry.retired.clone(), entry.floor.as_ref().and_then(|floor| floor.position)))
        .collect::<Vec<_>>();

    // The floor 0 lies at or below both caps: every incarnation, live and retired, takes it.
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(keyed(&floors), vec![
        (restored_at(7), None, Some(0)),
        (restored_at(4), retired(7, 8, 3), Some(0)),
        (birth.clone(), retired(4, 5, 4), Some(0)),
    ]);
    assert!(floors.seal.is_empty(), "a call under a configured principal is answered unsealed");

    // Raised to 6, above both caps: the live incarnation takes the floor, the incarnation the restore at 7 retired
    // takes that restore's cap, and birth, retired at 4, lies wholly below the floor and is not listed.
    writer.raise_floor(Lsn(5), 6).await;
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(6)), (restored_at(4), retired(7, 8, 3), Some(3))]);
    let chain = route.restore_chain(chain_request).await.unwrap();
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!(chain_markers(&chain), vec![(7, 8)]);
    let Some(proto::restore_chain_page::End::Floor(floor)) = chain.end else { panic!("the older restore is below the floor") };
    assert!(matches!(floor.evidence, Some(proto::restorable_floor::Evidence::Exact(_))));
    let verified = crate::protocol::seal_evidence::verify_restorable_floor(&id, &floor, &rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    assert_eq!((verified.position, verified.made_at), (6, Some(Lsn(5))));
    let mut against_wrong_version = floor.clone();
    against_wrong_version.cut.as_mut().unwrap().position = Some(5);
    assert!(crate::protocol::seal_evidence::verify_restorable_floor(&id, &against_wrong_version, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    assert!(floors.targets.is_empty());

    // A promotable fork born at 5 lowers every floor above its birth cut to it.
    let child = uuid::Uuid::from_u128(0xf0);
    rtdb_unit_store::lineage::record_child(
        fixture.cell.store(), db.0, child, rtdb_lineage::Birth::Fork { at: 5, as_of: Some(5) }, None, rtdb_lineage::BornOn::default(),
    ).await.unwrap();
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(5)), (restored_at(4), retired(7, 8, 3), Some(3))]);
    assert_eq!(floors.targets, vec![Bytes::copy_from_slice(child.as_bytes())]);

    let mut forged = floors.clone();
    forged.incarnations.swap(0, 1);
    assert!(crate::verbs::directory::restorable_floors_reply(&id, &forged).is_err());
}
