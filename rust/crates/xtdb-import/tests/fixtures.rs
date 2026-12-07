//! Fixture-driven tests for [`XtdbPageReader`] and [`ReplayGrouping`] against recorded
//! pgwire result pages and hand-authored refusal edge pages (Pass H D48m).

use rtdb_value::id::Keyword;
use rtdb_value::ordered::StructFields;
use rtdb_value::value::Value;
use rtdb_xtdb_import::{
    HistoryVerifier, ImportRefusal, PgwireColumn, PgwireFormat, PgwirePage, ReplayGrouping,
    XtdbPageReader,
};
use rtdb_xtdb_wire::TransitRefusal;
use serde::Deserialize;

#[derive(Deserialize)]
struct FixtureColumn {
    name: String,
    type_oid: u32,
    format: String,
}

#[derive(Deserialize)]
struct PageFixture {
    table: String,
    columns: Vec<FixtureColumn>,
    rows: Vec<Vec<Option<String>>>,
}

#[derive(Deserialize)]
struct RefusalEdgeSuite {
    cases: Vec<RefusalEdgeCase>,
}

#[derive(Deserialize)]
struct RefusalEdgeCase {
    name: String,
    table: String,
    expected_refusal: String,
    columns: Vec<FixtureColumn>,
    rows: Vec<Vec<Option<String>>>,
}

fn to_pgwire_page(columns: Vec<FixtureColumn>, rows: Vec<Vec<Option<String>>>) -> PgwirePage {
    PgwirePage {
        columns: columns
            .into_iter()
            .map(|c| PgwireColumn {
                name: c.name,
                type_oid: c.type_oid,
                format: match c.format.as_str() {
                    "Binary" => PgwireFormat::Binary,
                    _ => PgwireFormat::Text,
                },
            })
            .collect(),
        rows: rows
            .into_iter()
            .map(|r| r.into_iter().map(|c| c.map(String::into_bytes)).collect())
            .collect(),
    }
}

#[test]
fn recorded_users_history_round_trips_pgwire_groups_by_system_time_and_verifies() {
    let raw = include_str!("../fixtures/users_history.json");
    let fixture: PageFixture = serde_json::from_str(raw).expect("valid users_history fixture");

    let page = to_pgwire_page(fixture.columns, fixture.rows);
    let wire_bytes = XtdbPageReader::encode_wire_stream(&page);
    let parsed = XtdbPageReader::parse_wire_stream(&wire_bytes).expect("valid pgwire stream");
    let decoded = XtdbPageReader::decode_page(&fixture.table, &parsed).expect("valid source rows");
    assert_eq!(decoded.len(), 4);

    let batches = ReplayGrouping::group(decoded.clone());
    assert_eq!(batches.len(), 2, "two distinct source system_from instants");

    // Batch 0: 2024-01-01T00:00:00Z -> Alice (id=1) and Bob (id=2)
    assert_eq!(batches[0].table, "public.users");
    assert_eq!(batches[0].rows.len(), 2);
    assert_eq!(batches[0].rows[0].id, Value::I64(1));
    assert_eq!(
        batches[0].rows[0].columns.get("name"),
        Some(&Value::Utf8("Alice".to_owned()))
    );
    let mut expected_meta = StructFields::new();
    expected_meta.insert("role".to_owned(), Value::Keyword(Keyword::from_name("admin")));
    assert_eq!(
        batches[0].rows[0].columns.get("meta"),
        Some(&Value::Struct(expected_meta))
    );
    assert_eq!(batches[0].rows[1].id, Value::I64(2));
    assert!(batches[0].rows[1].valid_to.is_some());

    // Batch 1: 2024-01-02T00:00:00Z -> Alice Updated (id=1); zero-width row id=3 skipped.
    assert_eq!(batches[1].rows.len(), 1);
    assert_eq!(batches[1].rows[0].id, Value::I64(1));
    assert_eq!(
        batches[1].rows[0].columns.get("name"),
        Some(&Value::Utf8("Alice Updated".to_owned()))
    );
    assert!(batches[0].system_time < batches[1].system_time);

    let report = HistoryVerifier::verify(&batches, &decoded).expect("self-verification passes");
    assert_eq!(report.tables_checked, 1);
    assert_eq!(report.rows_verified, 3);
    assert_eq!(report.system_time_groups, 2);
}

#[test]
fn refusal_edge_pages_produce_typed_refusals() {
    let raw = include_str!("../fixtures/refusal_edges.json");
    let suite: RefusalEdgeSuite = serde_json::from_str(raw).expect("valid refusal_edges fixture");

    for case in suite.cases {
        let page = to_pgwire_page(case.columns, case.rows);
        let wire_bytes = XtdbPageReader::encode_wire_stream(&page);
        let parsed = XtdbPageReader::parse_wire_stream(&wire_bytes)
            .unwrap_or_else(|e| panic!("case '{}' wire parse failed: {e}", case.name));
        let err = XtdbPageReader::decode_page(&case.table, &parsed)
            .expect_err(&format!("case '{}' must refuse", case.name));

        match case.expected_refusal.as_str() {
            "clojure_form" => assert_eq!(
                err,
                ImportRefusal::UnsupportedTransit(TransitRefusal::ClojureForm),
                "case '{}'",
                case.name
            ),
            "throwable" => assert_eq!(
                err,
                ImportRefusal::UnsupportedTransit(TransitRefusal::Throwable),
                "case '{}'",
                case.name
            ),
            "path" => assert_eq!(
                err,
                ImportRefusal::UnsupportedTransit(TransitRefusal::Path),
                "case '{}'",
                case.name
            ),
            "key_fn" => assert_eq!(
                err,
                ImportRefusal::UnsupportedTransit(TransitRefusal::KeyFn),
                "case '{}'",
                case.name
            ),
            "unknown_tag" => assert_eq!(
                err,
                ImportRefusal::UnsupportedTransit(TransitRefusal::UnknownTag(
                    "custom/jvm-only".to_owned()
                )),
                "case '{}'",
                case.name
            ),
            "null_entity_id" => {
                assert_eq!(err, ImportRefusal::NullEntityId, "case '{}'", case.name)
            }
            "missing_system_from" => assert_eq!(
                err,
                ImportRefusal::MissingRequiredColumn("_system_from"),
                "case '{}'",
                case.name
            ),
            other => panic!("unexpected expected_refusal '{other}' in fixture"),
        }
    }
}

#[test]
fn truncated_pgwire_frame_is_refused() {
    let err = XtdbPageReader::parse_wire_stream(&[b'T', 0, 0, 0, 20, 0, 1]).unwrap_err();
    assert!(matches!(err, ImportRefusal::MalformedPgwireFrame(_)));
}
