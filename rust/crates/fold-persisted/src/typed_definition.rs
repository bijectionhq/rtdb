//! The stored typed table registry entry shared by the writer and retained reads.

use rtdb_typed::model::{Defined, TableName};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, ordered::StructFields, value::Value};

const ENCODING: &[u8] = b"rtdb.typed.definition\x01";
pub const DEFINITION_CELL: &str = "def";

pub fn definitions() -> TableRef { TableRef::new("sys", "_tables") }

pub fn definition_id(table: &TableName) -> Vec<u8> { table.to_string().into_bytes() }

pub fn encode_definition(defined: &Defined) -> Result<Value> {
    let mut body = ENCODING.to_vec();
    serde_json::to_writer(&mut body, defined).map_err(|error| invalid(error.to_string()))?;
    Ok(Value::Binary(body))
}

pub fn decode_definition(cells: &StructFields<Value>) -> Result<Defined> {
    let Some(Value::Binary(body)) = cells.get(DEFINITION_CELL) else {
        return Err(invalid("The typed registry row lacks a binary definition"));
    };
    decode_definition_bytes(Some(body))
}

pub fn decode_definition_bytes(body: Option<&[u8]>) -> Result<Defined> {
    let body = body.ok_or_else(|| invalid("The typed registry row lacks a binary definition"))?;
    let body = body.strip_prefix(ENCODING).ok_or_else(|| invalid("Unknown typed definition format"))?;
    serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_typed_registry_opens_only_the_current_definition_encoding() {
        let definition = Defined::fresh(rtdb_typed::model::legal_hold_definition());
        let row = |cell| StructFields::from([(DEFINITION_CELL.to_owned(), cell)]);
        assert_eq!(decode_definition(&row(encode_definition(&definition).unwrap())).unwrap(), definition);
        assert!(decode_definition(&row(Value::Utf8(serde_json::to_string(&definition).unwrap()))).is_err());
    }
}
