use super::*;

const DATABASE_ID: [u8; 16] = [7; 16];

fn applied(namespace: u8, position: u64) -> Applied {
    Applied { namespace: [namespace; 32], key: vec![namespace; 16], basis: Basis::new(DATABASE_ID, position).to_bytes(), system_time_micros: 10 }
}

fn fence() -> Fence {
    Fence {
        placement: Placement { epoch: 1, assignment: Some(Writer { assignment_id: [1; 16], db_writer: "writer".into() }) },
        applied: applied(1, 3),
    }
}

fn point() -> Point {
    Point::new("public.placement", "row".into(), Timestamp(0)).unwrap()
}

#[test]
fn branch_line_authorities_are_never_valid() {
    let provision = Authority::ProvisionBranch {
        fence: fence(), writer: applied(2, 4), request_digest: [6; 32],
        line: LineProvision {
            branch: "line".into(), registry: TableRef::new("public", "lines"), generation: [1; 16],
            owner: point(), clear_source_tables: Vec::new(),
        },
    };
    let family = Authority::OriginalFamilyWrite {
        fence: fence(), writer: applied(2, 4), branch: "authored".into(), created: Basis::new(DATABASE_ID, 2),
        group: [4; 16], session: [5; 32], request_digest: [6; 32], authoring_controls: BTreeSet::new(),
    };
    assert!(!provision.valid(DATABASE_ID));
    assert!(!family.valid(DATABASE_ID));
    assert!(Authority::Write { fence: fence(), writer: applied(2, 4) }.valid(DATABASE_ID));
}

#[test]
fn original_family_claim_scope_commits_to_the_session() {
    let mut authority = Authority::OriginalFamilyWrite {
        fence: fence(), writer: applied(2, 4), branch: "authored".into(), created: Basis::new(DATABASE_ID, 9),
        group: [4; 16], session: [5; 32], request_digest: [6; 32], authoring_controls: BTreeSet::new(),
    };
    let binding = authority.original_family_claim_scope([7; 32]).unwrap().binding;
    assert!(authority.original_family_claim_scope([0; 32]).is_err());
    let Authority::OriginalFamilyWrite { session, .. } = &mut authority else { unreachable!() };
    *session = [9; 32];
    assert_ne!(authority.original_family_claim_scope([7; 32]).unwrap().binding, binding);
}

#[test]
fn a_predecessor_read_names_every_receipt_and_batch_time_it_checks() {
    let predecessor = Predecessor { fence: fence(), writer: applied(2, 4), close: applied(3, 5), closure: [3; 16] };
    let request = Request {
        point: point(), namespace: [9; 32], expires_at: Timestamp(100), operation: Operation::Predecessor(predecessor),
    };
    let keys = request.read_keys(&rtdb_testkit::keys::lineage_keys());
    assert!(keys.contains(&db_writer::point(&rtdb_testkit::keys::lineage_keys(), &request.point.table, &request.point.id)));
    assert!(keys.contains(&placement_marker_key()));
    for (namespace, position) in [(1, 3), (2, 4), (3, 5)] {
        assert!(keys.contains(&db_writer::ReceiptRow::read_key(Some([namespace; 32]), &[namespace; 16])));
        assert!(keys.contains(&ReadKey::BatchTime { pos: position }));
    }
}

#[test]
fn an_applied_placement_writes_the_marker_an_empty_predecessor_reads() {
    let Effect::Put { table, cells, .. } = placement_marker() else { panic!("expected a marker put") };
    assert_eq!(table, receipts_table());
    let ReadKey::Receipt { namespace, key, .. } = placement_marker_key() else { panic!("expected a receipt key") };
    assert_eq!(cells.get(rtdb_fold_core::temporal::time_map::RECEIPT_KEY), Some(&Value::Binary(key)));
    assert_eq!(cells.get(rtdb_fold_core::temporal::time_map::RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(namespace.unwrap().to_vec())));
}
