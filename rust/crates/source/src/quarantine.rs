//! Core-fixed payload-free quarantine table schema (Pass F §3.3, M16).
//!
//! Under `RefusalPolicy::Quarantine`, a refusal writes one fixed-shape row in the same record as
//! the cursor advance holding ONLY: `upstream_id`, `lane`, `mark_at`, `mark_tier`, `refusal_code`,
//! `field_path`, `target_table` (if resolved), and `upstream_type` — ZERO payload and nothing
//! derived from record content, so erasure never needs a rule reaching quarantine rows.

use rtdb_source_state::{Lane, Tier};
use rtdb_tx::ingest::{QuarantineRow, SourceWrite};
use rtdb_value::{
    id::{EntityId, TableRef},
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};

pub const QUARANTINE_SCHEMA: &str = "rtdb_source";
pub const QUARANTINE_TABLE: &str = "refused";

pub fn quarantine_table() -> TableRef {
    TableRef::new(QUARANTINE_SCHEMA, QUARANTINE_TABLE)
}

/// Converts a payload-free [`QuarantineRow`] into its fixed-shape [`SourceWrite::Put`] inside
/// `rtdb_source.refused`.
pub fn quarantine_write(row: &QuarantineRow, valid_from: Timestamp) -> SourceWrite {
    let lane_str = match row.lane {
        Lane::Single => "single".to_owned(),
        Lane::Partition(p) => format!("partition:{p}"),
    };
    let tier_str = match row.mark.tier {
        Tier::Snapshot(seq) => format!("snapshot:{seq}"),
        Tier::Stream => "stream".to_owned(),
    };
    let id_key = format!(
        "{}/{}/{}/{}",
        row.upstream.dedupe_key(),
        lane_str,
        row.mark.at,
        tier_str
    );

    let mut doc = StructFields::default();
    doc.insert("upstream_id".into(), Value::Utf8(row.upstream.dedupe_key()));
    doc.insert("lane".into(), Value::Utf8(lane_str));
    doc.insert("mark_at".into(), Value::U64(row.mark.at));
    doc.insert("mark_tier".into(), Value::Utf8(tier_str));
    doc.insert("refusal_code".into(), Value::Utf8(row.refusal_code.as_code().into()));
    doc.insert("field_path".into(), Value::Utf8(row.field_path.join(".")));
    doc.insert(
        "target_table".into(),
        match &row.target_table {
            Some(t) => Value::Utf8(format!("{}.{}", t.schema, t.table)),
            None => Value::Null,
        },
    );
    doc.insert(
        "upstream_type".into(),
        match &row.upstream_type {
            Some(ty) => Value::Utf8(ty.clone()),
            None => Value::Null,
        },
    );

    SourceWrite::Put {
        table: quarantine_table(),
        id: EntityId::String(id_key),
        doc,
        valid_from,
        valid_to: None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{Mark, RefusalCode, UpstreamId};

    use super::*;

    #[test]
    fn quarantine_write_has_fixed_payload_free_shape() {
        let row = QuarantineRow {
            upstream: UpstreamId::postgres("sys-1", "app").unwrap(),
            lane: Lane::Single,
            mark: Mark::stream(77),
            refusal_code: RefusalCode::UnmappedType,
            field_path: vec!["payload".into(), "col".into()],
            target_table: Some(TableRef::new("public", "orders")),
            upstream_type: Some("public.citext".into()),
        };
        let SourceWrite::Put { table, doc, .. } = quarantine_write(&row, Timestamp(500)) else {
            panic!("expected put");
        };
        assert_eq!(table, quarantine_table());
        assert_eq!(doc.len(), 8);
        assert_eq!(doc.get("refusal_code"), Some(&Value::Utf8("rtdb/source-unmapped-type".into())));
        assert_eq!(doc.get("field_path"), Some(&Value::Utf8("payload.col".into())));
        assert_eq!(doc.get("upstream_type"), Some(&Value::Utf8("public.citext".into())));
    }
}
