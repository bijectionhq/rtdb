use crate::PlacedAttemptScope;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};

pub const AUTHORITY: &str = "bj_installation";
pub const FUNDED_RECEIPTS_TABLE: &str = "bj_fact_root_receipts";
pub const ADMISSION: &str = "bj_fact_root_admission";
const SEAT: &str = "funded_mutation_seat:v1";

/// One of the three bounded rows that authenticate a funded clock's terminal.
#[derive(Clone, Debug)]
pub struct FundedControl {
    table: &'static str,
    scope: PlacedAttemptScope,
    id: EntityId,
    expected: Option<Timestamp>,
    document: StructFields<Value>,
}

impl FundedControl {
    pub fn new(
        table: &str, scope: PlacedAttemptScope, expected: Option<Timestamp>,
        document: StructFields<Value>, check: bool,
    ) -> Result<Self> {
        let Some(Value::Utf8(id)) = document.get("_id") else { return Err(invalid()); };
        let table = match (table, id.as_str(), check, expected) {
            (AUTHORITY, "authority", true, Some(at)) if at.0 > 0 && document.len() == 3
                && matches!(document.get("database_id"), Some(Value::Binary(id)) if id.len() == 16 && id.as_slice() != [0; 16])
                && matches!(document.get("writer"), Some(Value::Binary(writer)) if writer.len() == 16) => AUTHORITY,
            (ADMISSION, SEAT, true, Some(at)) if at.0 > 0 && document.len() == 1 => ADMISSION,
            (FUNDED_RECEIPTS_TABLE, id, false, None) if !id.is_empty() && id.len() <= 256
                && id.is_ascii() && !id.bytes().any(|byte| byte.is_ascii_control())
                && matches!(document.get("fingerprint"), Some(Value::Binary(bytes)) if bytes.len() == 32)
                && matches!(document.get("funded_clock"), Some(Value::Binary(bytes)) if bytes.len() == 40)
                && document.len() <= 128 && document.keys().all(|name| name == "_id" || !name.starts_with('_')) => FUNDED_RECEIPTS_TABLE,
            _ => return Err(invalid()),
        };
        let control = Self { table, scope, id: EntityId::String(id.clone()), expected, document };
        if control.retained_bytes()? > 1024 * 1024 { return Err(invalid()); }
        Ok(control)
    }

    pub fn relation(&self) -> &str { self.table }
    pub fn table(&self) -> TableRef { TableRef::new("public", self.table) }
    pub fn id(&self) -> &EntityId { &self.id }
    pub fn expected(&self) -> Option<Timestamp> { self.expected }
    pub fn is_check(&self) -> bool { self.table != FUNDED_RECEIPTS_TABLE }
    pub fn replacement(&self) -> Option<&StructFields<Value>> { (!self.is_check()).then_some(&self.document) }
    pub fn scope(&self) -> PlacedAttemptScope { self.scope }
    pub fn document(&self) -> &StructFields<Value> { &self.document }

    pub fn retained_bytes(&self) -> Result<usize> {
        Value::document_retained_bytes(&self.document)?
            .checked_add(self.id.as_value().retained_bytes()?)
            .and_then(|bytes| bytes.checked_add(512 + self.table.len()))
            .ok_or_else(invalid)
    }

    pub fn source_header(&self) -> StructFields<Value> {
        StructFields::from([
            ("relation".into(), Value::Utf8(self.table.into())),
            ("scope".into(), Value::Binary(self.scope.encode().to_vec())),
            ("expected".into(), self.expected.map_or(Value::Null, |time| Value::I64(time.0))),
        ])
    }
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/funded-control", "Invalid funded receipt or clock check")
}

#[cfg(test)]
#[test]
fn a_funded_authority_header_preserves_the_original_scope_and_time() {
    let scope = PlacedAttemptScope::new("history", 3).unwrap();
    let expected = Timestamp(17);
    let row = StructFields::from([
        ("_id".into(), Value::Utf8("authority".into())),
        ("database_id".into(), Value::Binary(vec![9; 16])),
        ("writer".into(), Value::Binary(vec![5; 16])),
    ]);
    let control = FundedControl::new(AUTHORITY, scope, Some(expected), row, true).unwrap();
    assert_eq!(control.source_header(), StructFields::from([
        ("relation".into(), Value::Utf8(AUTHORITY.into())),
        ("scope".into(), Value::Binary(scope.encode().to_vec())),
        ("expected".into(), Value::I64(expected.0)),
    ]));
}
