use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{BinaryArray, Int64Array, RecordBatch};
use {{rtdb_value::coord::WriterEpoch, rtdb_budget::kernel::{Cut, DatabaseId as KernelDatabaseId}}, rtdb_value::coord::Version};

use super::*;

const DATABASE_ID: [u8; 32] = [3; 32];
const DATABASE: DatabaseId = DatabaseId([4; 16]);
const PRINCIPAL: Digest = [8; 32];

fn writer() -> WriterBinding {
    WriterBinding {
        database: DATABASE,
        db_log: KernelDatabaseId(DATABASE_ID),
        epoch: WriterEpoch(1),
    }
}

struct View {
    head: tx::Head,
    receipt: Option<tx::RetainedReceipt>,
    values: BTreeMap<tx::Key, tx::Value>,
}

impl tx::Predecessor for View {
    fn head(&self) -> tx::Head {
        self.head
    }

    fn receipt(
        &self,
        principal: &Digest,
        key: &[u8],
    ) -> Result<Option<tx::RetainedReceipt>, tx::Refusal> {
        assert_eq!(*principal, PRINCIPAL);
        assert_eq!(key, [9; 16]);
        Ok(self.receipt.clone())
    }

    fn changes(&self, _: &TableRef, _: Version) -> Result<&[tx::Change], tx::ChangeError> {
        Ok(&[])
    }

    fn value(&self, key: &tx::Key) -> Result<Option<&tx::Value>, tx::Refusal> {
        Ok(self.values.get(key))
    }
}

fn head(position: u64, micros: i64) -> tx::Head {
    tx::Head {
        cut: Cut {
            database_id: KernelDatabaseId(DATABASE_ID),
            through: Version(position),
        },
        time: Some(Timestamp(micros)),
    }
}

fn submit() -> proto::SubmitRequest {
    proto::SubmitRequest {
        database_id: DATABASE.to_wire(),
        retry_key: Bytes::from_static(&[9; 16]),
        requested_micros: Some(87),
        ..Default::default()
    }
}

fn put() -> (tx::Submit, (*const u8, *const u8)) {
    let rows = Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"\x00\xfe"])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"\xff\x00\x80")])),
                Arc::new(Int64Array::new_null(1)),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    let row = rows.get(0).unwrap();
    let addresses = (row.key.as_ptr(), row.value.unwrap().as_ptr());
    let mut request = submit();
    request.mutations = vec![proto::Mutation {
        op: Some(proto::mutation::Op::Put(proto::Key {
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            row: 0,
        })),
    }];
    (lower_data_submit(&writer(), &request, &rows).unwrap(), addresses)
}

#[test]
fn an_adapter_anchor_round_trips_into_the_lowered_submit_and_is_refused_while_an_absent_one_keeps_its_bytes() {
    use prost::Message as _;
    use rtdb_tx::transaction_api::request::Anchor;
    use rtdb_value::id::EntityId;

    let rows = Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"key"])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"value")])),
                Arc::new(Int64Array::new_null(1)),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    let mut unanchored = submit();
    unanchored.mutations = vec![proto::Mutation {
        op: Some(proto::mutation::Op::Put(proto::Key {
            table: Some(proto::Table { schema: "public".into(), name: "items".into() }),
            row: 0,
        })),
    }];
    let bytes = unanchored.encode_to_vec();
    let decoded = proto::SubmitRequest::decode(bytes.as_slice()).unwrap();
    assert_eq!(decoded.anchor, None);
    assert_eq!(proto::SubmitRequest { anchor: None, ..decoded.clone() }.encode_to_vec(), bytes, "an absent anchor adds no byte");
    let lowered = lower_data_submit(&writer(), &decoded, &rows).unwrap();
    assert_eq!(lowered.anchor, None);
    assert_eq!(refuse_anchored(&lowered), Ok(()));

    let anchored = proto::SubmitRequest {
        anchor: Some(proto::Anchor { group: "accounts".into(), locality: Bytes::from_static(b"\x00acme") }),
        ..unanchored.clone()
    };
    let decoded = proto::SubmitRequest::decode(anchored.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, anchored);
    let lowered = lower_data_submit(&writer(), &decoded, &rows).unwrap();
    assert_eq!(lowered.anchor, Some(Anchor { group: "accounts".into(), locality: EntityId::Binary(b"\x00acme".to_vec()) }));
    assert_eq!(tx::Submit { anchor: None, ..lowered.clone() }, lower_data_submit(&writer(), &unanchored, &rows).unwrap(),
        "the anchor is the only difference");
    assert_eq!(refuse_anchored(&lowered), Err(proto::refusal::Reason::Unsupported(proto::refusal::Unsupported {
        feature: "rtdb.place/anchor-unsupported".into(),
    })));
}

#[test]
fn adapter_native_submit_retains_exact_arrow_keys_and_values_after_lowering() {
    let (request, (key_address, value_address)) = put();
    let [tx::Op::Put { key, value }] = request.ops.as_slice() else {
        panic!("expected one lowered put")
    };
    assert_eq!(key.bytes.as_ref(), b"\x00\xfe");
    assert_eq!(value.as_ref(), b"\xff\x00\x80");
    assert_eq!(key.bytes.as_ptr(), key_address);
    assert_eq!(value.as_ptr(), value_address);
}

#[test]
fn saturating_add_lowers_the_crossing_row_and_charges_the_append_envelope() {
    let rows = |value: &[u8]| Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"counter".as_slice(), b"notice"])),
                Arc::new(BinaryArray::from_opt_vec(vec![None, Some(value)])),
                Arc::new(Int64Array::new_null(2)),
            ],
        ).unwrap(),
    ).unwrap();
    let key = |row| proto::Key {
        table: Some(proto::Table { schema: "public".into(), name: "items".into() }),
        row,
    };
    let mutation = proto::Mutation {
        op: Some(proto::mutation::Op::SaturatingAdd(proto::SaturatingBoundedAdd {
            key: Some(key(0)),
            requested_delta: 6,
            min: 0,
            max: 10,
            if_predecessor_at_least: Some(1),
            crossing: Some(proto::CounterCrossing { at: 10, put: Some(key(1)) }),
        })),
    };
    let mut request = submit();
    request.mutations = vec![mutation.clone()];
    let lowered = lower_data_submit(&writer(), &request, &rows(b"rollover")).unwrap();
    let [tx::Op::SaturatingAdd(add)] = lowered.ops.as_slice() else { panic!("expected a saturating add") };
    assert_eq!(add.key.bytes.as_ref(), b"counter");
    assert_eq!(add.if_predecessor_at_least, Some(1));
    let crossing = add.crossing.as_ref().unwrap();
    assert_eq!(crossing.at, 10);
    assert_eq!(crossing.put.bytes.as_ref(), b"notice");
    assert_eq!(crossing.value.as_ref(), b"rollover");

    let envelope = crate::protocol::APPEND_ENVELOPE;
    let large = vec![0; envelope.max_bytes_per_operation as usize];
    assert!(matches!(lower_data_submit(&writer(), &request, &rows(&large)), Err(DataSubmitError::EnvelopeExceeded)));
    request.mutations = vec![mutation; envelope.max_mutations as usize + 1];
    assert!(matches!(lower_data_submit(&writer(), &request, &rows(b"rollover")), Err(DataSubmitError::EnvelopeExceeded)));
}

#[test]
fn adapter_native_submit_returns_the_original_frame_identity_on_replay() {
    let (request, _) = put();
    let mut view = View {
        head: head(3, 83),
        receipt: None,
        values: BTreeMap::new(),
    };
    let SubmitDecision::Append(batch) =
        resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(87), 0).unwrap()
    else {
        panic!("expected a prepared append")
    };
    assert_eq!(batch.predecessor(), head(3, 83));
    assert_eq!(batch.position(), Version(4));
    assert_eq!(batch.time(), Timestamp(87));

    view.head = head(52, 1400);
    view.receipt = Some(tx::RetainedReceipt::Comparable {
        fingerprint: *batch.fingerprint(),
        recorded: tx::Recorded::Applied {
            head: head(4, 87),
            branch: tx::Branch::Primary,
            batch_digest: [4; 32],
            saturating_adds: vec![],
            row_deadlines: vec![],
        },
    });
    let SubmitDecision::Reply(SubmitResult::Applied(applied)) =
        resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(1410), 0).unwrap()
    else {
        panic!("expected replay of applied receipt")
    };
    assert_eq!(applied.cut, Some(cut(DATABASE, head(4, 87))));
    assert_eq!(applied.batch_digest.as_ref(), &[4; 32]);
    assert!(!applied.took_alternative);
}

#[test]
fn adapter_native_submit_is_fenced_when_the_predecessor_left_the_bound_log() {
    let (request, _) = put();
    let mut view = View {
        head: head(4, 87),
        receipt: None,
        values: BTreeMap::new(),
    };
    view.head.cut.database_id = KernelDatabaseId([12; 32]);
    assert!(matches!(
        resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(90), 0),
        Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced { epoch: None }))
    ));
}

#[test]
fn adapter_native_receipt_replay_preserves_the_original_database_cut() {
    use rtdb_tx::transact::Receipt;
    use rtdb_tx::transaction_api::settlement::Outcome as TxOutcome;
    use rtdb_value::coord::Cut as Basis;

    let digest = [7; 32];
    let mut receipt = Receipt {
        key: vec![9; 32],
        basis: Basis::new(DATABASE.0, 12),
        system_time: Timestamp(300),
        outcome: TxOutcome::Then,
        replayed: true,
        erasure: None,
        decision_clock: None,
        store_reading: None,
        adapter: Some(tx::Evidence::Applied {
            branch: tx::Branch::Alternative,
            batch_digest: digest,
            saturating_adds: vec![tx::SaturatingAddResult {
                mutation_ordinal: 2,
                effective_delta: 0,
                crossed: false,
            }],
            row_deadlines: vec![],
        }),
    };
    let Ok(SubmitResult::Applied(applied)) = receipt_submit(DATABASE, &receipt.clone().into()) else {
        panic!("expected the applied receipt");
    };
    assert_eq!(
        applied.cut,
        Some(proto::Cut {
            database_id: DATABASE.to_wire(),
            position: 12,
            time_micros: Some(300),
        })
    );
    assert!(applied.took_alternative);
    assert_eq!(applied.batch_digest.as_ref(), digest);
    assert_eq!(applied.saturating_adds, vec![proto::SaturatingAddResult {
        mutation_ordinal: 2, effective_delta: 0, crossed: false,
    }]);

    let other = DatabaseId([6; 16]);
    assert!(matches!(
        receipt_submit(other, &receipt.clone().into()),
        Err(proto::refusal::Reason::Unavailable(_))
    ));

    let mut confirmed = head(12, 300);
    confirmed.cut.database_id = rtdb_budget::kernel::log_database_id(other.0);
    receipt.adapter = Some(tx::Evidence::Validated {
        head: confirmed,
        branch: tx::Branch::Primary,
        requested: Timestamp(301),
    });
    assert!(matches!(
        receipt_submit(DATABASE, &receipt.clone().into()),
        Err(proto::refusal::Reason::Unavailable(_))
    ));
    confirmed.cut.database_id = rtdb_budget::kernel::log_database_id(DATABASE.0);
    receipt.adapter = Some(tx::Evidence::Validated {
        head: confirmed,
        branch: tx::Branch::Primary,
        requested: Timestamp(301),
    });
    let Ok(SubmitResult::Validated(validated)) = receipt_submit(DATABASE, &receipt.clone().into()) else {
        panic!("expected the validated receipt");
    };
    assert_eq!(validated.cut, applied.cut);
    assert_eq!(validated.requested_micros, Some(301));
}

#[test]
fn adapter_native_submit_selects_one_fallback_for_grouped_adds_and_assertions() {
    use proto::{alternative::Condition, guard::Predicate, mutation::Op};

    let rows = Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![
                    b"a",
                    b"b",
                    b"primary",
                    b"fallback",
                ])),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    None,
                    None,
                    Some(b"p"),
                    Some(b"f"),
                ])),
                Arc::new(Int64Array::new_null(4)),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    let key = |row| proto::Key {
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        row,
    };
    let add = |row| proto::BoundedAdd {
        key: Some(key(row)),
        delta: 1,
        min: 0,
        max: 2,
    };
    let absent = |row| proto::Guard {
        predicate: Some(Predicate::Absent(key(row))),
    };
    let conditions = [
        Condition::AddGroup(proto::BoundedAddGroup {
            adds: vec![add(0), add(1)],
        }),
        Condition::AssertAll(proto::AssertionGroup {
            guards: vec![absent(0), absent(1)],
        }),
    ];
    let view = View {
        head: head(3, 83),
        receipt: None,
        values: BTreeMap::from([(
            tx::Key {
                table: TableRef::new("public", "items"),
                bytes: Bytes::from_static(b"b"),
            },
            tx::Value::Counter(2),
        )]),
    };
    for condition in conditions {
        let mut request = submit();
        request.mutations = vec![proto::Mutation {
            op: Some(Op::Put(key(2))),
        }];
        request.alternative = Some(proto::Alternative {
            condition: Some(condition),
            on_false: vec![proto::Mutation {
                op: Some(Op::Put(key(3))),
            }],
        });

        let request = lower_data_submit(&writer(), &request, &rows).unwrap();
        let SubmitDecision::Append(batch) =
            resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(87), 0).unwrap()
        else {
            panic!("expected an ordered fallback");
        };
        let rtdb_tx::adapter::BatchOutcome::Writes { branch, writes, .. } = batch.outcome() else {
            panic!("expected one fallback effect");
        };
        assert_eq!(*branch, tx::Branch::Alternative);
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].key.bytes.as_ref(), b"fallback");
        assert_eq!(
            writes[0].value,
            Some(tx::Value::Bytes(Bytes::from_static(b"f")))
        );
    }
}

#[test]
fn adapter_native_submit_replays_the_recorded_refusal_at_its_original_cut() {
    let (request, _) = put();
    let mut view = View {
        head: head(3, 83),
        receipt: None,
        values: BTreeMap::new(),
    };
    let SubmitDecision::Append(batch) =
        resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(85), 0).unwrap()
    else {
        panic!("expected a prepared refusal");
    };
    let cause = tx::Refusal::LeadsTooFar;
    assert_eq!(batch.outcome(), &rtdb_tx::adapter::BatchOutcome::Refused(cause));
    let refused_at = head(batch.position().0, batch.time().0);
    view.head = head(8, 120);
    view.receipt = Some(tx::RetainedReceipt::Comparable {
        fingerprint: *batch.fingerprint(),
        recorded: tx::Recorded::Refused {
            head: refused_at,
            cause,
        },
    });

    let SubmitDecision::Reply(SubmitResult::RecordedRefusal {
        cut: replayed,
        reason,
    }) = resolve_submit(&writer(), &view, PRINCIPAL, &request, Timestamp(122), 0).unwrap()
    else {
        panic!("expected the original recorded refusal");
    };
    assert_eq!(replayed, cut(DATABASE, refused_at));
    assert_eq!(
        reason,
        proto::refusal::Reason::LeadsTooFar(proto::Empty {})
    );
}

#[test]
fn adapter_native_submit_requires_control_authority_for_either_branch() {
    let table = Some(proto::Table {
        schema: "public".into(),
        name: "items".into(),
    });
    let mutation = proto::Mutation {
        op: Some(proto::mutation::Op::Floor(proto::Floor {
            table: table.clone(),
            through: 2,
            permit_digest: Bytes::from_static(&[1; 32]),
        })),
    };
    let mut request = submit();
    request.mutations = vec![mutation.clone()];
    assert!(matches!(
        lower_data_submit(&writer(), &request, &Rows::empty()),
        Err(DataSubmitError::RequiresOrderedControl)
    ));

    request.mutations.clear();
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Assert(proto::Guard {
            predicate: Some(proto::guard::Predicate::Unchanged(proto::Unchanged {
                range: Some(proto::KeyRange {
                    table,
                    start: Bytes::new(),
                    end: None,
                }),
                since: 2,
            })),
        })),
        on_false: vec![mutation],
    });
    assert!(matches!(
        lower_data_submit(&writer(), &request, &Rows::empty()),
        Err(DataSubmitError::RequiresOrderedControl)
    ));
}

#[test]
fn addressed_row_deadline_edits_round_trip_their_original_event_identity() {
    use proto::row_deadline_edit::{Edit, Move};
    let prior = uuid::Uuid::from_u128(7);
    let next = uuid::Uuid::from_u128(8);
    let address = proto::RowDeadlineAddress {
        table: Some(proto::Table { schema: "public".into(), name: "items".into() }),
        row_key: Bytes::from_static(b"seat"),
        purpose: "expire".into(),
    };
    let lowered = lower_row_deadline(&proto::RowDeadlineEdit {
        address: Some(address.clone()),
        edit: Some(Edit::Move(Move { event_id: Bytes::copy_from_slice(prior.as_bytes()), at_micros: 50_000 })),
    }).unwrap();
    assert_eq!(lowered.edit, rtdb_log::deadline::row::Edit::Move { event_id: prior, at_micros: 50_000 });
    let result = complete_submit(writer().database, tx::Recorded::Applied {
        head: head(3, 83),
        branch: tx::Branch::Primary,
        batch_digest: [4; 32],
        saturating_adds: Vec::new(),
        row_deadlines: vec![tx::RowDeadlineEdited {
            address: lowered.address,
            mutation_ordinal: 1,
            armed: Some(rtdb_log::deadline::row::Armed { event_id: next, at_micros: 50_000 }),
        }],
    });
    let SubmitResult::Applied(applied) = result else { panic!("expected an applied result"); };
    let edited = &applied.row_deadlines[0];
    assert_eq!(edited.address.as_ref(), Some(&address));
    assert_eq!(edited.mutation_ordinal, 1);
    let Some(proto::row_deadline_edited::Outcome::Armed(armed)) = &edited.outcome else { panic!("expected an arming receipt"); };
    assert_eq!(armed.at_micros, 50_000);
    assert_eq!(armed.event_id.as_ref(), next.as_bytes());
    assert_eq!(armed.edit_generation, armed.event_id);
}
