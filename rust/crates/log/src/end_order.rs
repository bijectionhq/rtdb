//! Reads from the record that an End selects which order made the End.
//!
//! The record is the body of the Terminal control, whose type `rtdb-cell` owns (`PreparedTerminal`). [`stated_order`] reads the
//! few fields of it that name the order. The head is written with this order, and [`shown_order`] is the one way
//! to it for a reader.

use logkeeper_contract::Refusal;
use rtdb_value::end_order::EndOrder;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::head_annex::HeadAnnex;
use choice::{Holds, Scope, Source};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod choice;

#[derive(Deserialize)]
struct Selected {
    evidence: Option<Evidence>,
}

/// The evidence of a drop. Only one of a database that a name or a census lists was ordered.
#[derive(Deserialize)]
struct Evidence {
    #[serde(rename = "Named")]
    named: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct Named {
    record: Record,
    scope: Scope,
}

#[derive(Deserialize)]
struct Record {
    holds: Holds,
}

/// The order in the `record` that an End selects. `None` for an End that no drop order made.
pub fn stated_order(record: &[u8]) -> Result<Option<EndOrder>, Refusal> {
    let selected: Selected = serde_json::from_slice(record).map_err(|_| Refusal::Corrupted)?;
    let Some(kept) = selected.evidence.and_then(|evidence| evidence.named) else { return Ok(None) };
    let Named { record, scope } = serde_json::from_str(kept.get()).map_err(|_| Refusal::Corrupted)?;
    Ok(match choice::source(record.holds, scope) {
        Source::Unordered => None,
        Source::Recorded => Some(EndOrder::recorded(kept.get().as_bytes())),
        Source::Release { statement, restore, quarantine } =>
            Some(EndOrder::on_release(&statement, restore.as_ref(), quarantine.as_ref())),
    })
}

/// The order of an End whose head has `annex` and selects `record`. `Corrupted` where the head shows another one.
pub fn shown_order(annex: &[u8], record: &[u8]) -> Result<Option<EndOrder>, Refusal> {
    let shown = HeadAnnex::decode(annex).ok_or(Refusal::Corrupted)?.end_order;
    let stated = stated_order(record)?;
    if !crate::scoped_head::order_matches(stated.map(|order| *order.bytes()), shown.map(|order| *order.bytes())) {
        return Err(Refusal::Corrupted);
    }
    Ok(stated)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::head_annex::{ControlDigest, ControlKind};

    use super::*;

    fn record(restore: Value, decision: Value, scope: Value) -> Vec<u8> {
        json!({ "predecessor": 3, "database": "x", "cut": 4, "over_restore": null, "evidence": { "Named": {
            "name": "orders", "scope": scope,
            "record": { "unreadable_by_micros": 9, "holds": { "ordered": { "restore": restore, "decision": decision } } },
        } } }).to_string().into_bytes()
    }

    #[test]
    fn a_record_names_its_release_with_the_restore_and_the_quarantine_and_any_other_order_by_itself() {
        let released = json!({ "released": { "statement": vec![5u8; 32], "fence_version": null } });
        let quarantined = json!({ "Quarantined": { "version": 3, "evidence_digest": vec![6u8; 32] } });
        let named = |restore, decision, scope| stated_order(&record(restore, decision, scope)).unwrap().unwrap();
        assert_eq!(named(json!(vec![4u8; 32]), released.clone(), quarantined), EndOrder::on_release(&[5; 32], Some(&[4; 32]), Some(&[6; 32])));
        assert_eq!(named(Value::Null, released, json!("Ordinary")), EndOrder::on_release(&[5; 32], None, None));

        let none = |position: u64| json!({ "none_stands": { "database": "x", "position": position, "fence_version": 2 } });
        let others = [none(7), none(8), json!("target_only"), json!({ "parent_end": { "database": "x", "position": 7 } })]
            .map(|decision| named(Value::Null, decision, json!("Ordinary")));
        for (at, order) in others.iter().enumerate() { assert!(!others[..at].contains(order), "{at}"); }

        assert_eq!(stated_order(&record(Value::Null, json!({ "later": {} }), json!("Ordinary"))), Err(Refusal::Corrupted));
        for unordered in [
            json!({ "predecessor": 3 }), json!({ "predecessor": 3, "evidence": { "database": "x", "sealed_batch": null } }),
            json!({ "predecessor": 3, "evidence": { "Unbound": { "record": { "holds": "unbound" } } } }),
        ] {
            assert_eq!(stated_order(unordered.to_string().as_bytes()), Ok(None));
        }
    }

    #[test]
    fn release_evidence_preserves_the_two_optional_fields_independently() {
        let released = json!({ "released": { "statement": vec![5u8; 32] } });
        let quarantined = json!({ "Quarantined": { "evidence_digest": vec![6u8; 32] } });
        let restore_only = record(json!(vec![4u8; 32]), released.clone(), json!("Ordinary"));
        let quarantine_only = record(Value::Null, released, quarantined);
        assert_eq!(stated_order(&restore_only), Ok(Some(EndOrder::on_release(&[5; 32], Some(&[4; 32]), None))));
        assert_eq!(stated_order(&quarantine_only), Ok(Some(EndOrder::on_release(&[5; 32], None, Some(&[6; 32])))));
        let unbound = json!({ "evidence": { "Named": { "record": { "holds": "unbound" }, "scope": "Ordinary" } } });
        assert_eq!(stated_order(unbound.to_string().as_bytes()), Ok(None));
        let family = json!({ "evidence": { "Named": { "record": { "holds": { "family": {
            "root": "00000000-0000-0000-0000-000000000001", "statement": { "restore": null, "decision": "target_only" },
        } } }, "scope": "Ordinary" } } });
        assert_eq!(stated_order(family.to_string().as_bytes()), Ok(None), "the order names the root of the family alone");
    }

    #[test]
    fn a_head_that_shows_another_order_than_its_record_names_none() {
        let released = |by: u8| record(Value::Null, json!({ "released": { "statement": vec![by; 32], "fence_version": null } }), json!("Ordinary"));
        let shows = |end_order| HeadAnnex {
            end_order, control_digest: Some(ControlDigest { kind: ControlKind::Terminal, digest: [1; 32] }), ..HeadAnnex::default()
        }.encode().unwrap();
        let order = stated_order(&released(5)).unwrap().unwrap();
        let annex = shows(Some(order));
        assert_eq!(shown_order(&annex, &released(5)), Ok(Some(order)));
        assert_eq!(shown_order(&annex, &released(6)), Err(Refusal::Corrupted), "the order of another drop");
        assert_eq!(shown_order(&annex, b"{}"), Err(Refusal::Corrupted), "a record without an order");
        assert_eq!(shown_order(&shows(None), &released(5)), Err(Refusal::Corrupted), "a head that shows no order");
        assert_eq!(shown_order(&shows(None), b"{}"), Ok(None));
    }
}
