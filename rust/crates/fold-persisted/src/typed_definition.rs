//! The stored typed table registry entry shared by the writer and retained reads.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{Arc, OnceLock, RwLock},
};

use rtdb_schema::model::{Defined, TableName};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::TableRef, ordered::StructFields, value::Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope;

pub const DEFINITION_CELL: &str = "def";

const DEFINITION_CACHE_CAP: usize = 2048;
const TLS_CACHE_CAP: usize = 16;

thread_local! {
    static TLS_DEFINITIONS: RefCell<Vec<(Arc<[u8]>, Arc<Defined>)>> = const { RefCell::new(Vec::new()) };
    static TLS_ENCODED_DEFINITIONS: RefCell<Vec<(Defined, Arc<[u8]>)>> = const { RefCell::new(Vec::new()) };
}

fn definition_cache() -> &'static RwLock<BTreeMap<u64, (Arc<[u8]>, Arc<Defined>)>> {
    static CACHE: OnceLock<RwLock<BTreeMap<u64, (Arc<[u8]>, Arc<Defined>)>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(BTreeMap::new()))
}

fn tls_lookup(body: &[u8]) -> Option<Arc<Defined>> {
    TLS_DEFINITIONS.with(|cell| {
        let mut cache = cell.borrow_mut();
        let pos = cache.iter().position(|(raw, _)| envelope::same_definition(raw, body))?;
        let found = Arc::clone(&cache.get(pos)?.1);
        if pos != 0 {
            let entry = cache.remove(pos);
            cache.insert(0, entry);
        }
        Some(found)
    })
}

fn tls_insert(raw: Arc<[u8]>, parsed: Arc<Defined>) {
    TLS_DEFINITIONS.with(|cell| {
        let mut cache = cell.borrow_mut();
        let existing = cache.iter().position(|(body, _)| envelope::same_definition(body, &raw));
        if let Some(pos) = envelope::displaced_slot(existing, cache.len(), TLS_CACHE_CAP) {
            cache.remove(pos);
        }
        cache.insert(0, (raw, parsed));
    });
}

pub fn definitions() -> TableRef { TableRef::new("rtdb", "_tables") }

pub fn definition_id(table: &TableName) -> Vec<u8> {
    envelope::registry_key(table.schema.as_bytes(), table.name.as_bytes())
}

/// Stack-allocated fast path for [`definition_id`] when the encoded key is at most 128 bytes.
pub fn with_definition_id<R>(table: &TableName, f: impl FnOnce(&[u8]) -> R) -> R {
    let s = table.schema.as_bytes();
    let t = table.name.as_bytes();
    let total = s.len() + 1 + t.len();
    if total <= 128 {
        let mut buf = [0u8; 128];
        buf[..s.len()].copy_from_slice(s);
        buf[s.len()] = b'.';
        buf[s.len() + 1..total].copy_from_slice(t);
        return f(&buf[..total]);
    }
    let owned = definition_id(table);
    f(&owned)
}

pub fn encode_definition(defined: &Defined) -> Result<Value> {
    if let Some(hit) = TLS_ENCODED_DEFINITIONS.with(|cell| {
        let mut cache = cell.borrow_mut();
        let pos = cache.iter().position(|(cached, _)| cached == defined)?;
        let encoded = Arc::clone(&cache.get(pos)?.1);
        if pos != 0 {
            let entry = cache.remove(pos);
            cache.insert(0, entry);
        }
        Some(encoded)
    }) {
        return Ok(Value::Binary(hit.to_vec()));
    }
    let mut body = envelope::begin();
    body.reserve(512);
    serde_json::to_writer(&mut body, defined).map_err(|error| invalid(error.to_string()))?;
    let cached: Arc<[u8]> = Arc::from(body.as_slice());
    TLS_ENCODED_DEFINITIONS.with(|cell| {
        let mut cache = cell.borrow_mut();
        let existing = cache.iter().position(|(item, _)| item == defined);
        if let Some(pos) = envelope::displaced_slot(existing, cache.len(), TLS_CACHE_CAP) {
            cache.remove(pos);
        }
        cache.insert(0, (defined.clone(), cached));
    });
    Ok(Value::Binary(body))
}

pub fn decode_definition(cells: &StructFields<Value>) -> Result<Defined> {
    decode_definition_shared(cells).map(|defined| (*defined).clone())
}

pub fn decode_definition_shared(cells: &StructFields<Value>) -> Result<Arc<Defined>> {
    decode_definition_bytes_shared(match cells.get(DEFINITION_CELL) {
        Some(Value::Binary(body)) => Some(body.as_slice()),
        _ => None,
    })
}

pub fn decode_definition_bytes(body: Option<&[u8]>) -> Result<Defined> {
    decode_definition_bytes_shared(body).map(|defined| (*defined).clone())
}

pub fn decode_definition_bytes_shared(body: Option<&[u8]>) -> Result<Arc<Defined>> {
    let body = envelope::payload(body).map_err(|why| match why {
        envelope::Invalid::Missing => invalid("The typed registry row lacks a binary definition"),
        envelope::Invalid::Format => invalid("Unknown typed definition format"),
    })?;
    if let Some(parsed) = tls_lookup(body) {
        return Ok(parsed);
    }
    let key = envelope::fingerprint(body);
    if let Ok(cache) = definition_cache().read()
        && let Some((raw, parsed)) = cache.get(&key)
        && envelope::same_definition(raw, body)
    {
        let parsed = Arc::clone(parsed);
        tls_insert(Arc::clone(raw), Arc::clone(&parsed));
        return Ok(parsed);
    }
    let parsed: Arc<Defined> = Arc::new(serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))?);
    let raw: Arc<[u8]> = Arc::from(body);
    if let Ok(mut cache) = definition_cache().write() {
        if envelope::starts_over(cache.len(), DEFINITION_CACHE_CAP) {
            cache.clear();
        }
        cache.insert(key, (Arc::clone(&raw), Arc::clone(&parsed)));
    }
    tls_insert(raw, Arc::clone(&parsed));
    Ok(parsed)
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_registry_key_uses_the_two_names_in_display_order() {
        let table = TableName { schema: "app".into(), name: "café".into() };
        assert_eq!(definition_id(&table), "app.café".as_bytes());
        assert_eq!(definition_id(&table), table.to_string().into_bytes());
    }

    #[test]
    fn the_typed_registry_opens_only_the_current_definition_encoding() {
        let definition = Defined::fresh(rtdb_bounds::bound::bounds_table());
        let row = |cell| StructFields::from([(DEFINITION_CELL.to_owned(), cell)]);
        let encoded = encode_definition(&definition).unwrap();
        let json = serde_json::to_vec(&definition).unwrap();
        let expected = [b"rtdb.typed.definition\x01".as_slice(), &json].concat();
        assert_eq!(encoded, Value::Binary(expected));
        assert_eq!(decode_definition(&row(encoded)).unwrap(), definition);
        let wrong = [b"rtdb.typed.definition\x02".as_slice(), &json].concat();
        assert!(decode_definition_bytes(Some(&wrong)).is_err());
        assert!(decode_definition_bytes(None).is_err());
        assert!(decode_definition(&row(Value::Utf8(serde_json::to_string(&definition).unwrap()))).is_err());
    }
}
