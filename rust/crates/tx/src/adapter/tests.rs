use std::cell::Cell;

use bytes::Bytes;
use {rtdb_value::id::TableRef, rtdb_budget::kernel::{Cut, DatabaseId}};
use crate::adapter_request::{Alternative, AssertionGroup, BoundedAddGroup, ByteRange, Change, CounterCrossing, Key, SaturatingBoundedAdd};

use super::*;

const DATABASE_ID: DatabaseId = DatabaseId([3; 32]);
const PRINCIPAL: Digest = [8; 32];

struct View {
    head: Head,
    values: BTreeMap<Key, Value>,
    changes: BTreeMap<TableRef, Vec<Change>>,
    floor: Version,
    receipt: Option<RetainedReceipt>,
    receipt_expires_at: Option<Timestamp>,
    unavailable: Option<Key>,
    value_reads: Cell<usize>,
    change_reads: Cell<usize>,
}

impl Default for View {
    fn default() -> Self {
        Self {
            head: head(5, Some(100)),
            values: BTreeMap::new(),
            changes: BTreeMap::new(),
            floor: Version(0),
            receipt: None,
            receipt_expires_at: None,
            unavailable: None,
            value_reads: Cell::new(0),
            change_reads: Cell::new(0),
        }
    }
}

impl Predecessor for View {
    fn head(&self) -> Head {
        self.head
    }

    fn receipt(&self, principal: &Digest, key: &[u8]) -> Result<Option<RetainedReceipt>, Refusal> {
        assert_eq!(*principal, PRINCIPAL);
        assert_eq!(key, [9; 16]);
        let expired = self
            .receipt_expires_at
            .zip(self.head.time)
            .is_some_and(|(expiry, history_time)| history_time >= expiry);
        Ok(self.receipt.clone().map(|receipt| {
            if expired {
                RetainedReceipt::Expired
            } else {
                receipt
            }
        }))
    }

    fn changes(&self, table: &TableRef, after: Version) -> Result<&[Change], ChangeError> {
        self.change_reads.set(self.change_reads.get() + 1);
        if after < self.floor {
            return Err(ChangeError::Retired { floor: self.floor });
        }
        Ok(self.changes.get(table).map_or(&[], Vec::as_slice))
    }

    fn value(&self, key: &Key) -> Result<Option<&Value>, Refusal> {
        self.value_reads.set(self.value_reads.get() + 1);
        if self.unavailable.as_ref() == Some(key) {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(self.values.get(key))
    }
}

fn head(position: u64, time: Option<i64>) -> Head {
    Head {
        cut: Cut {
            database_id: DATABASE_ID,
            through: Version(position),
        },
        time: time.map(Timestamp),
    }
}

fn key(bytes: &[u8]) -> Key {
    Key {
        table: TableRef::new("public", "shared"),
        bytes: Bytes::copy_from_slice(bytes),
    }
}

fn range(start: &[u8], end: &[u8]) -> ByteRange {
    ByteRange::new(start.to_vec(), Some(end.to_vec())).unwrap()
}

fn unchanged(start: &[u8], end: &[u8], since: u64) -> Guard {
    Guard::Unchanged {
        table: key(start).table,
        range: range(start, end),
        since,
    }
}

fn submit() -> Submit {
    Submit {
        database_id: DATABASE_ID.0,
        retry_key: vec![9; 16],
        requested: Timestamp(110),
        guards: Vec::new(),
        ops: Vec::new(),
        alternative: None,
        anchor: None,
    }
}

fn put(bytes: &[u8]) -> Op {
    Op::Put {
        key: key(bytes),
        value: Bytes::from_static(&[1, 2, 3]),
    }
}

fn bounded(delta: i64, min: i64, max: i64) -> BoundedAdd {
    BoundedAdd {
        key: key(b"counter"),
        delta,
        min,
        max,
    }
}

#[test]
fn saturating_add_uses_wide_headroom_and_only_moves_in_the_requested_direction() {
    let min = i64::MIN;
    let max = i64::MAX;
    assert_eq!(effective_delta(min, max, min, max), max);
    assert_eq!(effective_delta(max, min, min, max), min);
    assert_eq!(effective_delta(max - 1, max, min, max), 1);
    assert_eq!(effective_delta(min + 1, min, min, max), -1);
    assert_eq!(effective_delta(12, 1, 0, 10), 0);
    assert_eq!(effective_delta(-2, -1, 0, 10), 0);
    assert_eq!(effective_delta(-2, 1, 0, 10), 1);
    assert_eq!(effective_delta(12, -1, 0, 10), -1);
}

#[test]
fn saturating_add_checks_predecessor_eligibility_and_crosses_in_mutation_order() {
    let mut request = submit();
    let counter = SaturatingBoundedAdd {
        key: key(b"counter"),
        requested_delta: 9,
        min: 0,
        max: 5,
        if_predecessor_at_least: None,
        crossing: Some(CounterCrossing { at: 5, put: key(b"notice"), value: Bytes::from_static(b"rollover") }),
    };
    request.ops = vec![
        Op::Add(bounded(2, 0, 9)),
        Op::SaturatingAdd(counter.clone()),
        Op::SaturatingAdd(SaturatingBoundedAdd { max: 10, if_predecessor_at_least: Some(5), ..counter }),
    ];
    let mut view = View::default();
    let BatchOutcome::Writes { writes, saturating_adds, .. } = append(decide(&view, &request)).into_outcome() else {
        panic!("expected counter and crossing writes");
    };
    assert_eq!(writes, vec![
        Write { key: key(b"counter"), value: Some(Value::Counter(2)) },
        Write { key: key(b"counter"), value: Some(Value::Counter(5)) },
        Write { key: key(b"notice"), value: Some(Value::Bytes(Bytes::from_static(b"rollover"))) },
    ]);
    assert_eq!(saturating_adds, vec![
        SaturatingAddResult { mutation_ordinal: 1, effective_delta: 3, crossed: true },
        SaturatingAddResult { mutation_ordinal: 2, effective_delta: 0, crossed: false },
    ]);

    view.values.insert(key(b"counter"), Value::Counter(5));
    let BatchOutcome::Writes { saturating_adds, .. } = append(decide(&view, &request)).into_outcome() else {
        panic!("expected the overlap to have headroom");
    };
    assert_eq!(saturating_adds, vec![
        SaturatingAddResult { mutation_ordinal: 1, effective_delta: 0, crossed: false },
        SaturatingAddResult { mutation_ordinal: 2, effective_delta: 3, crossed: false },
    ]);
}

fn decide(view: &View, submit: &Submit) -> Result<Resolution, Refusal> {
    resolve(view, PRINCIPAL, submit, Timestamp(120), 0)
}

fn append(result: Result<Resolution, Refusal>) -> PreparedBatch {
    let Resolution::Append(batch) = result.unwrap() else {
        panic!("expected one append");
    };
    batch
}

#[test]
fn per_guard_basis_counts_erases_and_the_first_conflicting_position() {
    let mut view = View::default();
    view.changes.insert(
        key(b"").table,
        vec![
            Change {
                at: Version(2),
                touch: Touch::Key(b"x".to_vec()),
            },
            Change {
                at: Version(4),
                touch: Touch::Erase(range(b"a", b"c")),
            },
        ],
    );
    let mut request = submit();
    request.guards = vec![unchanged(b"a", b"c", 3), unchanged(b"x", b"y", 1)];
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::AssertFailed { guard: 1 })
    );
    request.guards[1] = unchanged(b"x", b"y", 2);
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::AssertFailed { guard: 0 })
    );
    request.guards[0] = unchanged(b"c", b"d", 3);
    assert!(matches!(
        decide(&view, &request),
        Ok(Resolution::Validated {
            head: Head {
                cut: Cut {
                    through: Version(5),
                    ..
                },
                ..
            },
            ..
        })
    ));
    view.floor = Version(3);
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::BasisRetired {
            guard: 1,
            floor: Version(3)
        })
    );
    request.guards[1] = unchanged(b"x", b"y", 6);
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::BasisAfterPredecessor {
            guard: 1,
            predecessor: Version(5)
        })
    );
}

#[test]
fn failed_assert_selects_only_the_fallback_and_unavailable_evidence_refuses() {
    let view = View {
        floor: Version(2),
        ..Default::default()
    };
    let mut request = submit();
    request.ops.push(put(b"primary"));
    request.alternative = Some(Alternative {
        condition: Condition::Assert(unchanged(b"k", b"m", 1)),
        on_false: vec![put(b"fallback")],
    });
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::BasisRetired {
            guard: 0,
            floor: Version(2)
        })
    );
    let mut view = View::default();
    view.values
        .insert(key(b"present"), Value::Bytes(Bytes::new()));
    request.alternative.as_mut().unwrap().condition =
        Condition::Assert(Guard::Absent(key(b"present")));
    assert_eq!(
        append(decide(&view, &request)).outcome,
        BatchOutcome::Writes {
            branch: Branch::Alternative,
            writes: vec![Write {
                key: key(b"fallback"),
                value: Some(Value::Bytes(Bytes::from_static(&[1, 2, 3])))
            }],
            saturating_adds: vec![],
            row_deadlines: vec![],
        }
    );
}

#[test]
fn a_conditional_add_applies_before_primary_adds_and_starts_at_zero() {
    let mut request = submit();
    request.ops.push(Op::Add(bounded(2, 0, 9)));
    request.alternative = Some(Alternative {
        condition: Condition::Add(bounded(4, 0, 4)),
        on_false: vec![put(b"fallback")],
    });
    let mut view = View::default();
    let prepared = append(decide(&view, &request));
    assert_eq!(
        prepared.outcome,
        BatchOutcome::Writes {
            branch: Branch::Primary,
            writes: vec![4, 6]
                .into_iter()
                .map(|value| Write {
                    key: key(b"counter"),
                    value: Some(Value::Counter(value))
                })
                .collect(),
            saturating_adds: vec![],
            row_deadlines: vec![],
        }
    );
    view.values
        .insert(key(b"counter"), Value::Counter(i64::MAX));
    assert!(matches!(
        append(decide(&view, &request)).outcome,
        BatchOutcome::Writes {
            branch: Branch::Alternative,
            ..
        }
    ));
    request.alternative = None;
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::CounterBound { mutation: 0 })
    );
    view.values
        .insert(key(b"counter"), Value::Bytes(Bytes::from_static(&[0; 8])));
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::CounterType { mutation: 0 })
    );
}

#[test]
fn validation_uses_the_confirmed_cut_and_resend_revalidates_without_time_assignment() {
    let mut view = View {
        head: head(2, None),
        ..Default::default()
    };
    let mut request = submit();
    request.requested = Timestamp::MAX;
    request.ops = vec![put(b"primary")];
    request.alternative = Some(Alternative {
        condition: Condition::Assert(unchanged(b"k", b"m", 1)),
        on_false: vec![],
    });
    view.changes.insert(
        key(b"k").table,
        vec![Change {
            at: Version(2),
            touch: Touch::Key(b"k".to_vec()),
        }],
    );
    assert_eq!(
        decide(&view, &request),
        Ok(Resolution::Validated {
            head: head(2, None),
            branch: Branch::Alternative,
            requested: Timestamp::MAX
        })
    );
    view.head = head(6, Some(200));
    assert_eq!(
        decide(&view, &request),
        Ok(Resolution::Validated {
            head: head(6, Some(200)),
            branch: Branch::Alternative,
            requested: Timestamp::MAX
        })
    );
}

#[test]
fn an_explicit_time_is_recorded_exactly_and_replays_before_guard_or_clock() {
    let mut view = View::default();
    let mut request = submit();
    request.ops.push(put(b"body"));
    request.guards.push(Guard::Absent(key(b"body")));
    let prepared = append(decide(&view, &request));
    assert_eq!(prepared.position, Version(6));
    assert_eq!(prepared.time, Timestamp(110));
    assert_eq!(prepared.observed, Timestamp(120));
    let recorded = Recorded::Applied {
        head: head(6, Some(110)),
        branch: Branch::Primary,
        batch_digest: [4; 32],
        saturating_adds: vec![],
        row_deadlines: vec![],
    };
    view.head = head(9, Some(200));
    view.receipt = Some(RetainedReceipt::Comparable {
        fingerprint: prepared.fingerprint,
        recorded: recorded.clone(),
    });
    view.values.insert(key(b"body"), Value::Bytes(Bytes::new()));
    view.value_reads.set(0);
    assert_eq!(decide(&view, &request), Ok(Resolution::Replay(recorded)));
    assert_eq!(view.value_reads.get(), 0);
    request.requested = Timestamp(999);
    assert_eq!(decide(&view, &request), Err(Refusal::KeyConflict));
    view.receipt = Some(RetainedReceipt::Redacted { position: Version(6) });
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::RetryUnverifiable { position: Version(6) })
    );
    assert_eq!(view.value_reads.get(), 0);
}

#[test]
fn a_nonadvancing_time_leaves_the_retry_key_available() {
    let mut request = submit();
    request.ops.push(put(b"body"));
    let view = View::default();
    request.requested = Timestamp(100);
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(100) })
    );

    request.requested = Timestamp(101);
    let accepted = append(decide(&view, &request));
    assert_eq!(accepted.time, Timestamp(101));
    assert!(matches!(accepted.outcome, BatchOutcome::Writes { .. }));
}

#[test]
fn excessive_times_refuse_at_the_ordered_fallback() {
    let mut request = submit();
    request.ops.push(put(b"body"));
    let view = View::default();
    request.requested = Timestamp(121);
    assert_eq!(
        append(decide(&view, &request)).outcome,
        BatchOutcome::Refused(Refusal::LeadsTooFar)
    );
    assert_eq!(
        append(resolve(&view, PRINCIPAL, &request, Timestamp(120), 1)).time,
        Timestamp(121)
    );
    request.requested = Timestamp::MAX;
    assert_eq!(
        resolve(&view, PRINCIPAL, &request, Timestamp::MAX, 0),
        Err(Refusal::ClockExhausted)
    );
}

#[test]
fn a_group_applies_all_counter_writes_before_the_primary_program() {
    let mut request = submit();
    let first = bounded(1, 0, 9);
    let second = BoundedAdd {
        key: key(b"other"),
        ..first.clone()
    };
    request.alternative = Some(Alternative {
        condition: Condition::AddGroup(BoundedAddGroup::new(vec![first, second]).unwrap()),
        on_false: vec![put(b"denied")],
    });
    request.ops.push(Op::Add(bounded(2, 0, 9)));
    let mut view = View::default();
    view.values.insert(key(b"other"), Value::Counter(4));
    let writes = [(b"counter".as_slice(), 1), (b"other", 5), (b"counter", 3)]
        .into_iter()
        .map(|(bytes, value)| Write {
            key: key(bytes),
            value: Some(Value::Counter(value)),
        })
        .collect();
    assert_eq!(
        append(decide(&view, &request)).outcome,
        BatchOutcome::Writes {
            branch: Branch::Primary,
            writes,
            saturating_adds: vec![],
            row_deadlines: vec![],
        }
    );
}

#[test]
fn a_group_applies_only_the_fallback_if_any_counter_fails_its_bound() {
    let mut request = submit();
    let first = bounded(1, 0, 9);
    let second = BoundedAdd {
        key: key(b"other"),
        ..first.clone()
    };
    request.alternative = Some(Alternative {
        condition: Condition::AddGroup(BoundedAddGroup::new(vec![first, second]).unwrap()),
        on_false: vec![put(b"denied")],
    });
    request.ops.push(put(b"primary"));
    let mut view = View::default();
    view.values.insert(key(b"other"), Value::Counter(i64::MAX));
    assert_eq!(
        append(decide(&view, &request)).outcome,
        BatchOutcome::Writes {
            branch: Branch::Alternative,
            writes: vec![Write {
                key: key(b"denied"),
                value: Some(Value::Bytes(Bytes::from_static(&[1, 2, 3]))),
            }],
            saturating_adds: vec![],
            row_deadlines: vec![],
        }
    );
    request.alternative.as_mut().unwrap().on_false.clear();
    assert_eq!(
        decide(&view, &request),
        Ok(Resolution::Validated {
            head: view.head,
            branch: Branch::Alternative,
            requested: request.requested,
        })
    );
}

#[test]
fn a_group_refuses_later_unavailable_or_invalid_typed_evidence_after_a_bound_failure() {
    let mut request = submit();
    let first = bounded(10, 0, 9);
    let second = BoundedAdd {
        key: key(b"other"),
        ..first.clone()
    };
    assert!(BoundedAddGroup::new(vec![first.clone(), first.clone()]).is_none());
    assert!(BoundedAddGroup::new(Vec::new()).is_none());
    request.alternative = Some(Alternative {
        condition: Condition::AddGroup(BoundedAddGroup::new(vec![first, second]).unwrap()),
        on_false: vec![put(b"denied")],
    });
    let mut view = View::default();
    view.values
        .insert(key(b"other"), Value::Bytes(Bytes::from_static(&[0; 8])));
    assert_eq!(
        decide(&view, &request),
        Err(Refusal::CounterType { mutation: 1 })
    );
    view.unavailable = Some(key(b"other"));
    assert_eq!(decide(&view, &request), Err(Refusal::EvidenceUnavailable));
}

#[test]
fn a_prepared_write_shares_the_submitted_key_and_value_storage() {
    let mut request = submit();
    let key = Key {
        table: TableRef::new("public", "shared"),
        bytes: Bytes::from(vec![42; 256]),
    };
    let value = Bytes::from(vec![90; 1_024]);
    request.ops.push(Op::Put {
        key: key.clone(),
        value: value.clone(),
    });
    let prepared = append(decide(&View::default(), &request));
    let BatchOutcome::Writes { writes, .. } = prepared.outcome() else {
        panic!("expected a prepared write");
    };
    assert_eq!(writes[0].key.bytes.as_ptr(), key.bytes.as_ptr());
    let Some(Value::Bytes(retained)) = &writes[0].value else {
        panic!("expected an opaque value");
    };
    assert_eq!(retained.as_ptr(), value.as_ptr());
}

#[test]
fn shared_bytes_and_streaming_preserve_the_canonical_receipt_fingerprint() {
    let mut request = submit();
    let value = vec![42; 320];
    let encoded = encoding::encode(&value).unwrap();
    let shared = Bytes::from(value);
    assert_eq!(encoding::encode(&shared).unwrap(), encoded);
    request.ops.push(Op::Put {
        key: key(b"body"),
        value: shared,
    });
    let mut previous = Sha256::new();
    previous.update(b"rtdb.adapter.v1/submit\0");
    previous.update(encoding::encode(&request).unwrap());
    let expected: Digest = previous.finalize().into();
    assert_eq!(
        *append(decide(&View::default(), &request)).fingerprint(),
        expected
    );
}

#[test]
fn an_anchor_enters_the_submit_fingerprint_and_an_absent_anchor_keeps_it() {
    use crate::transaction_api::request::Anchor;
    use rtdb_value::id::EntityId;

    let mut request = submit();
    request.ops.push(put(b"body"));
    let mut previous = Sha256::new();
    previous.update(b"rtdb.adapter.v1/submit\0");
    previous.update(encoding::encode(&request).unwrap());
    let unanchored: Digest = previous.finalize().into();
    assert_eq!(fingerprint(&request).unwrap(), unanchored, "no anchor, no change");

    let anchored = |group: &str, locality: &[u8]| Submit {
        anchor: Some(Anchor { group: group.into(), locality: EntityId::Binary(locality.to_vec()) }),
        ..request.clone()
    };
    let accounts = anchored("accounts", b"acme");
    assert_eq!(encoding::encode(&accounts).unwrap(), encoding::encode(&request).unwrap(), "the positional encoding never carries it");
    let digest = fingerprint(&accounts).unwrap();
    assert_ne!(digest, unanchored);
    assert_ne!(digest, fingerprint(&anchored("accounts", b"globex")).unwrap());
    assert_ne!(digest, fingerprint(&anchored("", b"acme")).unwrap());
    assert_eq!(digest, fingerprint(&anchored("accounts", b"acme")).unwrap());
}

#[test]
fn a_retry_expires_only_at_the_confirmed_history_time() {
    let mut request = submit();
    request.ops.push(put(b"body"));
    let mut view = View::default();
    let prepared = append(decide(&view, &request));
    let recorded = Recorded::Applied {
        head: head(6, Some(110)),
        branch: Branch::Primary,
        batch_digest: [4; 32],
        saturating_adds: vec![],
        row_deadlines: vec![],
    };
    view.head = head(6, Some(110));
    view.receipt = Some(RetainedReceipt::Comparable {
        fingerprint: prepared.fingerprint,
        recorded: recorded.clone(),
    });
    view.receipt_expires_at = Some(Timestamp(200));
    assert_eq!(
        resolve(&view, PRINCIPAL, &request, Timestamp::MAX, 0),
        Ok(Resolution::Replay(recorded))
    );
    view.head = head(7, Some(200));
    assert_eq!(
        resolve(&view, PRINCIPAL, &request, Timestamp(99), 0),
        Err(Refusal::KeyExpired)
    );
}

#[test]
fn grouped_assertions_choose_one_branch_from_the_same_predecessor() {
    let mut view = View::default();
    let mut request = submit();
    request.ops.push(put(b"primary"));
    let first = key(b"first");
    let second = key(b"second");
    assert!(AssertionGroup::new(vec![]).is_none());
    request.alternative = Some(Alternative {
        condition: Condition::AssertAll(
            AssertionGroup::new(vec![
                Guard::Absent(first.clone()),
                Guard::Absent(second.clone()),
            ])
            .unwrap(),
        ),
        on_false: vec![put(b"denied")],
    });
    let BatchOutcome::Writes { branch, writes, .. } = append(decide(&view, &request)).into_outcome()
    else {
        panic!("expected a primary write");
    };
    assert_eq!(branch, Branch::Primary);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].key, key(b"primary"));
    view.values.insert(first, Value::Bytes(Bytes::new()));
    let BatchOutcome::Writes { branch, writes, .. } = append(decide(&view, &request)).into_outcome()
    else {
        panic!("expected a fallback write");
    };
    assert_eq!(branch, Branch::Alternative);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].key, key(b"denied"));
    view.unavailable = Some(second);
    assert_eq!(decide(&view, &request), Err(Refusal::EvidenceUnavailable));
}

#[test]
fn a_refused_batch_replays_its_original_cut_after_the_requested_time_becomes_admissible() {
    let mut request = submit();
    request.requested = Timestamp(130);
    request.ops.push(put(b"body"));
    let mut view = View::default();
    let prepared = append(decide(&view, &request));
    assert_eq!(
        prepared.outcome,
        BatchOutcome::Refused(Refusal::LeadsTooFar)
    );
    let recorded = Recorded::Refused {
        head: head(prepared.position.0, Some(prepared.time.0)),
        cause: Refusal::LeadsTooFar,
    };
    view.head = head(7, Some(125));
    let new = append(resolve(&view, PRINCIPAL, &request, Timestamp(135), 0));
    assert_eq!(new.time, request.requested);
    assert!(matches!(new.outcome, BatchOutcome::Writes { .. }));
    view.receipt = Some(RetainedReceipt::Comparable {
        fingerprint: prepared.fingerprint,
        recorded: recorded.clone(),
    });
    assert_eq!(
        resolve(&view, PRINCIPAL, &request, Timestamp(135), 0),
        Ok(Resolution::Replay(recorded))
    );
}

#[test]
fn submit_frame_recovers_selected_writes_and_replays_at_the_original_cut() {
    let mut view = View::default();
    view.values.insert(key(b"present"), Value::Counter(0));
    let mut request = submit();
    request.ops.push(put(b"primary"));
    request.alternative = Some(Alternative {
        condition: Condition::Assert(Guard::Absent(key(b"present"))),
        on_false: vec![
            put(b"alternative"),
            Op::Add(bounded(7, 0, 9)),
            Op::Delete(key(b"present")),
        ],
    });
    let prepared = append(decide(&view, &request));
    let bytes = prepared.encode_frame().unwrap();
    assert_eq!(prepared.encode_frame().unwrap(), bytes);
    let frame = SubmitFrame::decode(&bytes).unwrap();
    assert_eq!(frame.predecessor(), view.head);
    assert_eq!(frame.head(), head(6, Some(110)));
    assert_eq!(frame.observed(), Timestamp(120));
    assert_eq!(frame.principal(), &PRINCIPAL);
    assert_eq!(frame.retry_key(), request.retry_key);
    assert_eq!(
        frame.outcome(),
        &BatchOutcome::Writes {
            branch: Branch::Alternative,
            writes: vec![
                Write {
                    key: key(b"alternative"),
                    value: Some(Value::Bytes(Bytes::from_static(&[1, 2, 3])))
                },
                Write {
                    key: key(b"counter"),
                    value: Some(Value::Counter(7))
                },
                Write {
                    key: key(b"present"),
                    value: None
                },
            ],
            saturating_adds: vec![],
            row_deadlines: vec![],
        }
    );
    let stored_frame_digest = [32; 32];
    view.receipt = Some(
        frame
            .retained_receipt(head(6, Some(110)), stored_frame_digest)
            .unwrap(),
    );
    view.head = head(9, Some(200));
    assert_eq!(
        decide(&view, &request),
        Ok(Resolution::Replay(Recorded::Applied {
            head: head(6, Some(110)),
            branch: Branch::Alternative,
            batch_digest: stored_frame_digest,
            saturating_adds: vec![],
            row_deadlines: vec![],
        }))
    );
    request.ops.push(put(b"different"));
    assert_eq!(decide(&view, &request), Err(Refusal::KeyConflict));
}

#[test]
fn submit_frame_recovers_each_recorded_time_refusal() {
    for (requested, lead, cause) in [
        (111, 10, Refusal::LeadsTooFar),
        (i64::MAX, u64::MAX, Refusal::ClockExhausted),
    ] {
        let mut view = View::default();
        let mut request = submit();
        request.requested = Timestamp(requested);
        request.ops.push(put(b"x"));
        let prepared = append(resolve(&view, PRINCIPAL, &request, Timestamp(100), lead));
        let bytes = prepared.encode_frame().unwrap();
        let frame = SubmitFrame::decode(&bytes).unwrap();
        assert_eq!(frame.outcome(), &BatchOutcome::Refused(cause));
        let applied = head(6, Some(101));
        view.receipt = Some(frame.retained_receipt(applied, [4; 32]).unwrap());
        view.head = head(9, Some(210));
        assert_eq!(
            decide(&view, &request),
            Ok(Resolution::Replay(Recorded::Refused {
                head: applied,
                cause
            }))
        );
    }
}

#[test]
fn submit_frame_refuses_invalid_bytes_and_mismatched_application_identity() {
    let mut request = submit();
    request.ops.push(put(b"body"));
    let mut bytes = append(decide(&View::default(), &request))
        .encode_frame()
        .unwrap();
    let frame = SubmitFrame::decode(&bytes).unwrap();
    let foreign = Head {
        cut: Cut {
            database_id: DatabaseId([7; 32]),
            through: Version(6),
        },
        time: Some(Timestamp(110)),
    };
    for wrong_head in [
        foreign,
        head(5, Some(110)),
        head(6, Some(111)),
        head(6, None),
    ] {
        assert_eq!(
            frame
                .retained_receipt(wrong_head, [4; 32])
                .unwrap_err()
                .code,
            "rtdb.adapter/invalid-submit-frame"
        );
    }
    for end in 0..bytes.len() {
        assert!(SubmitFrame::decode(&bytes[..end]).is_err());
    }
    bytes.push(0);
    assert!(SubmitFrame::decode(&bytes).is_err());
    bytes.pop();
    bytes[0] = 2;
    assert!(SubmitFrame::decode(&bytes).is_err());
}

#[test]
fn a_row_deadline_receipt_replays_its_original_arming_decision() {
    use crate::adapter_request::RowDeadlineAddress;
    use rtdb_log::deadline::row::Edit;

    let row = key(b"seat");
    let edit = Op::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress { key: row.clone(), role: "expire".to_owned() },
        edit: Edit::Set { at_micros: 123_456 },
    });
    let mut request = submit();
    request.ops = vec![Op::Put { key: row.clone(), value: Bytes::from_static(b"reserved") }, edit.clone()];
    let mut view = View::default();
    let prepared = append(decide(&view, &request)).at_log_position(Version(8)).unwrap();
    let bytes = prepared.encode_frame().unwrap();
    let frame = SubmitFrame::decode(&bytes).unwrap();
    let BatchOutcome::Writes { row_deadlines, .. } = frame.outcome() else { panic!("expected an applied frame"); };
    let armed = row_deadlines[0].armed.unwrap();
    assert_eq!(row_deadlines[0].mutation_ordinal, 1);
    assert_eq!(armed.at_micros, 123_456);
    assert_eq!(armed.event_id, deadline_event(frame.fingerprint(), prepared.time(), Version(8), 1));

    let recorded = frame.evidence([4; 32]).recorded(frame.head()).unwrap();
    view.receipt = Some(RetainedReceipt::Comparable { fingerprint: *frame.fingerprint(), recorded: recorded.clone() });
    view.head = head(9, Some(250));
    assert_eq!(decide(&view, &request), Ok(Resolution::Replay(recorded)));

    let missing = Submit { ops: vec![edit], ..request };
    assert_eq!(decide(&View::default(), &missing), Err(Refusal::RowDeadline { mutation: 0 }));
}
