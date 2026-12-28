//! Reads from the record that an End selects which order made the End.
//!
//! The record is the body of the Terminal control, whose type `rtdb-cell` owns (`PreparedTerminal`). [`stated_order`] reads the
//! few fields of it that name the order. The head is written with this order, and [`shown_order`] is the one way
//! to it for a reader.

use logkeeper_proto::Cause;
use rtdb_domain::end_order::EndOrder;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::head_annex::HeadAnnex;
use choice::Basis;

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
}

#[derive(Deserialize)]
struct Record {
    basis: Basis,
}

/// The order in the `record` that an End selects. `None` for an End that no drop order made.
pub fn stated_order(record: &[u8]) -> Result<Option<EndOrder>, Cause> {
    let selected: Selected = serde_json::from_slice(record).map_err(|_| Cause::Corrupted)?;
    let Some(kept) = selected.evidence.and_then(|evidence| evidence.named) else { return Ok(None) };
    let Named { record } = serde_json::from_str(kept.get()).map_err(|_| Cause::Corrupted)?;
    Ok(match record.basis {
        Basis::Unbound => None,
        Basis::Ordered { .. } => Some(EndOrder::recorded(kept.get().as_bytes())),
    })
}

/// The order of an End whose head has `annex` and selects `record`. `Corrupted` where the head shows another one.
pub fn shown_order(annex: &[u8], record: &[u8]) -> Result<Option<EndOrder>, Cause> {
    let shown = HeadAnnex::decode(annex).ok_or(Cause::Corrupted)?.end_order;
    let stated = stated_order(record)?;
    if !crate::scoped_head::order_matches(stated.map(|order| *order.bytes()), shown.map(|order| *order.bytes())) {
        return Err(Cause::Corrupted);
    }
    Ok(stated)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::{head_annex::Control, scoped_head::EvidenceDigest};

    use super::*;

    #[test]
    fn a_head_that_shows_another_order_than_its_record_names_none() {
        let stated = |version: u64| json!({ "evidence": { "Named": {
            "record": { "basis": { "ordered": { "expected_version": version } } }
        } } }).to_string().into_bytes();
        let shows = |end_order| HeadAnnex {
            end_order, control: Some(Control::Terminal { digest: EvidenceDigest::stored([1; 32]) }), ..HeadAnnex::default()
        }.encode().unwrap();
        let order = stated_order(&stated(5)).unwrap().unwrap();
        let annex = shows(Some(order));
        assert_eq!(shown_order(&annex, &stated(5)), Ok(Some(order)));
        assert_eq!(shown_order(&annex, &stated(6)), Err(Cause::Corrupted), "the order of another drop");
        assert_eq!(shown_order(&annex, b"{}"), Err(Cause::Corrupted), "a record without an order");
        assert_eq!(shown_order(&shows(None), &stated(5)), Err(Cause::Corrupted), "a head that shows no order");
        assert_eq!(shown_order(&shows(None), b"{}"), Ok(None));
    }
}
