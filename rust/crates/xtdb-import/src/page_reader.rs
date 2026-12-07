//! Passive pgwire result-page decoder for XTDB full-history queries.

use std::collections::BTreeMap;

use rtdb_value::sql_time::parse_sql_timestamp_micros;
use rtdb_value::value::Value;
use rtdb_xtdb_wire::TransitCodec;

use crate::error::ImportRefusal;

pub const PG_OID_BOOL: u32 = 16;
pub const PG_OID_INT8: u32 = 20;
pub const PG_OID_INT2: u32 = 21;
pub const PG_OID_INT4: u32 = 23;
pub const PG_OID_TEXT: u32 = 25;
pub const PG_OID_FLOAT4: u32 = 700;
pub const PG_OID_FLOAT8: u32 = 701;
pub const PG_OID_TIMESTAMPTZ: u32 = 1184;
pub const PG_OID_UUID: u32 = 2950;
pub const PG_OID_TRANSIT_JSON: u32 = 16384;
pub const PG_OID_TRANSIT_MSGPACK: u32 = 16385;

/// Wire cell format in a pgwire `RowDescription` column entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgwireFormat {
    Text = 0,
    Binary = 1,
}

/// Column metadata decoded from a pgwire `RowDescription` ('T') message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgwireColumn {
    pub name: String,
    pub type_oid: u32,
    pub format: PgwireFormat,
}

/// A decoded pgwire result page holding its `RowDescription` and raw `DataRow` payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgwirePage {
    pub columns: Vec<PgwireColumn>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
}

/// One decoded bitemporal source row read from XTDB over pgwire.
#[derive(Clone, Debug, PartialEq)]
pub struct SourceRow {
    pub table: String,
    pub id: Value,
    /// Source `_system_from` in microseconds since Unix epoch.
    pub system_from: i64,
    /// Source `_system_to` in microseconds since Unix epoch (`None` = end of time / current).
    pub system_to: Option<i64>,
    /// Source `_valid_from` in microseconds since Unix epoch.
    pub valid_from: i64,
    /// Source `_valid_to` in microseconds since Unix epoch (`None` = end of time / unbounded).
    pub valid_to: Option<i64>,
    /// Non-system document columns in deterministic sorted key order (excluding `_id` and temporal columns).
    pub columns: BTreeMap<String, Value>,
}

/// Builds the XTDB SQL full-history query for `table`, rejecting invalid identifiers.
pub fn history_query_sql(table: &str) -> Result<String, ImportRefusal> {
    if table.is_empty()
        || !table
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'$'))
    {
        return Err(ImportRefusal::InvalidTableName(table.to_owned()));
    }
    let quoted = table
        .split('.')
        .map(|part| format!("\"{part}\""))
        .collect::<Vec<_>>()
        .join(".");
    Ok(format!(
        "SELECT *, _system_from, _system_to, _valid_from, _valid_to \
         FROM {quoted} FOR ALL VALID_TIME FOR ALL SYSTEM_TIME \
         ORDER BY _system_from, _id"
    ))
}

/// Passive decoder turning raw pgwire wire streams (`RowDescription` + `DataRow`) into typed
/// [`SourceRow`]s using [`TransitCodec`] for Transit columns.
pub struct XtdbPageReader;

impl XtdbPageReader {
    /// Parses raw PostgreSQL wire v3 backend messages (`'T'`, `'D'`, `'C'`, `'Z'`) into a [`PgwirePage`].
    pub fn parse_wire_stream(mut bytes: &[u8]) -> Result<PgwirePage, ImportRefusal> {
        let mut columns: Option<Vec<PgwireColumn>> = None;
        let mut rows = Vec::new();

        while !bytes.is_empty() {
            if bytes.len() < 5 {
                return Err(ImportRefusal::MalformedPgwireFrame(
                    "truncated pgwire message header".into(),
                ));
            }
            let tag = bytes[0];
            let declared_len =
                i32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
            if declared_len < 4 {
                return Err(ImportRefusal::MalformedPgwireFrame(format!(
                    "invalid pgwire message length {declared_len}"
                )));
            }
            let payload_len = (declared_len as usize) - 4;
            let frame_end = 5usize.checked_add(payload_len).ok_or_else(|| {
                ImportRefusal::MalformedPgwireFrame("pgwire message length overflow".into())
            })?;
            if frame_end > bytes.len() {
                return Err(ImportRefusal::MalformedPgwireFrame(format!(
                    "truncated pgwire message '{}': need {} bytes, have {}",
                    tag as char,
                    frame_end,
                    bytes.len()
                )));
            }
            let payload = &bytes[5..frame_end];
            bytes = &bytes[frame_end..];

            match tag {
                b'T' => {
                    columns = Some(parse_row_description(payload)?);
                }
                b'D' => {
                    let cols = columns.as_ref().ok_or_else(|| {
                        ImportRefusal::MalformedPgwireFrame(
                            "DataRow received before RowDescription".into(),
                        )
                    })?;
                    let row = parse_data_row(payload, cols.len())?;
                    rows.push(row);
                }
                b'C' | b'Z' | b'I' | b'N' => {
                    // CommandComplete, ReadyForQuery, EmptyQueryResponse, NoticeResponse
                }
                other => {
                    return Err(ImportRefusal::MalformedPgwireFrame(format!(
                        "unexpected pgwire backend message tag 0x{other:02x}"
                    )));
                }
            }
        }

        let columns = columns.ok_or_else(|| {
            ImportRefusal::MalformedPgwireFrame("pgwire stream contained no RowDescription".into())
        })?;
        Ok(PgwirePage { columns, rows })
    }

    /// Decodes a parsed [`PgwirePage`] for `table` into typed [`SourceRow`]s.
    pub fn decode_page(table: &str, page: &PgwirePage) -> Result<Vec<SourceRow>, ImportRefusal> {
        let id_idx = find_column(&page.columns, "_id")
            .ok_or(ImportRefusal::MissingRequiredColumn("_id"))?;
        let sys_from_idx = find_column(&page.columns, "_system_from")
            .ok_or(ImportRefusal::MissingRequiredColumn("_system_from"))?;
        let sys_to_idx = find_column(&page.columns, "_system_to");
        let valid_from_idx = find_column(&page.columns, "_valid_from")
            .ok_or(ImportRefusal::MissingRequiredColumn("_valid_from"))?;
        let valid_to_idx = find_column(&page.columns, "_valid_to");

        let mut decoded = Vec::with_capacity(page.rows.len());
        for raw_row in &page.rows {
            if raw_row.len() != page.columns.len() {
                return Err(ImportRefusal::ColumnCountMismatch {
                    expected: page.columns.len(),
                    actual: raw_row.len(),
                });
            }

            let id = match &raw_row[id_idx] {
                None => return Err(ImportRefusal::NullEntityId),
                Some(bytes) => decode_cell(&page.columns[id_idx], bytes)?,
            };
            if matches!(id, Value::Null | Value::Undefined) {
                return Err(ImportRefusal::NullEntityId);
            }

            let system_from = decode_required_timestamp(
                "_system_from",
                &page.columns[sys_from_idx],
                raw_row[sys_from_idx].as_deref(),
            )?;
            let system_to = match sys_to_idx {
                Some(idx) => decode_optional_timestamp(
                    "_system_to",
                    &page.columns[idx],
                    raw_row[idx].as_deref(),
                )?,
                None => None,
            };
            let valid_from = decode_required_timestamp(
                "_valid_from",
                &page.columns[valid_from_idx],
                raw_row[valid_from_idx].as_deref(),
            )?;
            let valid_to = match valid_to_idx {
                Some(idx) => decode_optional_timestamp(
                    "_valid_to",
                    &page.columns[idx],
                    raw_row[idx].as_deref(),
                )?,
                None => None,
            };

            let mut columns = BTreeMap::new();
            for (idx, col) in page.columns.iter().enumerate() {
                if idx == id_idx
                    || idx == sys_from_idx
                    || Some(idx) == sys_to_idx
                    || idx == valid_from_idx
                    || Some(idx) == valid_to_idx
                {
                    continue;
                }
                let value = match &raw_row[idx] {
                    None => Value::Null,
                    Some(bytes) => decode_cell(col, bytes)?,
                };
                columns.insert(col.name.clone(), value);
            }

            decoded.push(SourceRow {
                table: table.to_owned(),
                id,
                system_from,
                system_to,
                valid_from,
                valid_to,
                columns,
            });
        }
        Ok(decoded)
    }

    /// Encodes a [`PgwirePage`] into standard PostgreSQL wire v3 backend bytes (`T`, `D*`, `C`, `Z`).
    /// Used for generating and round-tripping recorded fixture pages.
    pub fn encode_wire_stream(page: &PgwirePage) -> Vec<u8> {
        let mut out = Vec::new();

        // RowDescription ('T')
        let mut desc = Vec::new();
        desc.extend_from_slice(&(page.columns.len() as i16).to_be_bytes());
        for col in &page.columns {
            desc.extend_from_slice(col.name.as_bytes());
            desc.push(0);
            desc.extend_from_slice(&0i32.to_be_bytes()); // table OID
            desc.extend_from_slice(&0i16.to_be_bytes()); // column attr num
            desc.extend_from_slice(&col.type_oid.to_be_bytes());
            desc.extend_from_slice(&(-1i16).to_be_bytes()); // type size
            desc.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
            desc.extend_from_slice(&(col.format as i16).to_be_bytes());
        }
        push_frame(&mut out, b'T', &desc);

        // DataRow ('D')
        for row in &page.rows {
            let mut body = Vec::new();
            body.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in row {
                match cell {
                    None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                        body.extend_from_slice(bytes);
                    }
                }
            }
            push_frame(&mut out, b'D', &body);
        }

        // CommandComplete ('C') + ReadyForQuery ('Z')
        let tag = format!("SELECT {}\0", page.rows.len());
        push_frame(&mut out, b'C', tag.as_bytes());
        push_frame(&mut out, b'Z', b"I");
        out
    }
}

fn push_frame(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
}

fn parse_row_description(mut bytes: &[u8]) -> Result<Vec<PgwireColumn>, ImportRefusal> {
    if bytes.len() < 2 {
        return Err(ImportRefusal::MalformedPgwireFrame(
            "truncated RowDescription column count".into(),
        ));
    }
    let count = i16::from_be_bytes([bytes[0], bytes[1]]);
    if count < 0 {
        return Err(ImportRefusal::MalformedPgwireFrame(format!(
            "negative RowDescription column count {count}"
        )));
    }
    bytes = &bytes[2..];
    let mut columns = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let Some(nul) = bytes.iter().position(|&b| b == 0) else {
            return Err(ImportRefusal::MalformedPgwireFrame(
                "unterminated column name in RowDescription".into(),
            ));
        };
        let name = std::str::from_utf8(&bytes[..nul])
            .map_err(|e| ImportRefusal::MalformedPgwireFrame(format!("non-UTF-8 column name: {e}")))?
            .to_owned();
        bytes = &bytes[nul + 1..];
        if bytes.len() < 18 {
            return Err(ImportRefusal::MalformedPgwireFrame(format!(
                "truncated RowDescription metadata for column '{name}'"
            )));
        }
        let type_oid = u32::from_be_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]);
        let format_code = i16::from_be_bytes([bytes[16], bytes[17]]);
        let format = match format_code {
            0 => PgwireFormat::Text,
            1 => PgwireFormat::Binary,
            other => {
                return Err(ImportRefusal::MalformedPgwireFrame(format!(
                    "invalid pgwire format code {other} for column '{name}'"
                )));
            }
        };
        bytes = &bytes[18..];
        columns.push(PgwireColumn { name, type_oid, format });
    }
    if !bytes.is_empty() {
        return Err(ImportRefusal::MalformedPgwireFrame(
            "trailing bytes in RowDescription".into(),
        ));
    }
    Ok(columns)
}

fn parse_data_row(mut bytes: &[u8], expected_cols: usize) -> Result<Vec<Option<Vec<u8>>>, ImportRefusal> {
    if bytes.len() < 2 {
        return Err(ImportRefusal::MalformedPgwireFrame(
            "truncated DataRow column count".into(),
        ));
    }
    let count = i16::from_be_bytes([bytes[0], bytes[1]]);
    if count < 0 {
        return Err(ImportRefusal::MalformedPgwireFrame(format!(
            "negative DataRow column count {count}"
        )));
    }
    if count as usize != expected_cols {
        return Err(ImportRefusal::ColumnCountMismatch {
            expected: expected_cols,
            actual: count as usize,
        });
    }
    bytes = &bytes[2..];
    let mut cells = Vec::with_capacity(expected_cols);
    for _ in 0..expected_cols {
        if bytes.len() < 4 {
            return Err(ImportRefusal::MalformedPgwireFrame(
                "truncated DataRow cell length".into(),
            ));
        }
        let len = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        bytes = &bytes[4..];
        if len == -1 {
            cells.push(None);
        } else if len < -1 {
            return Err(ImportRefusal::MalformedPgwireFrame(format!(
                "invalid DataRow cell length {len}"
            )));
        } else {
            let len = len as usize;
            if len > bytes.len() {
                return Err(ImportRefusal::MalformedPgwireFrame(
                    "truncated DataRow cell payload".into(),
                ));
            }
            cells.push(Some(bytes[..len].to_vec()));
            bytes = &bytes[len..];
        }
    }
    if !bytes.is_empty() {
        return Err(ImportRefusal::MalformedPgwireFrame(
            "trailing bytes in DataRow".into(),
        ));
    }
    Ok(cells)
}

fn find_column(columns: &[PgwireColumn], name: &str) -> Option<usize> {
    columns.iter().position(|c| c.name == name)
}

fn decode_required_timestamp(
    column: &'static str,
    col: &PgwireColumn,
    bytes: Option<&[u8]>,
) -> Result<i64, ImportRefusal> {
    decode_optional_timestamp(column, col, bytes)?.ok_or_else(|| ImportRefusal::InvalidTimestamp {
        column,
        detail: "required timestamp column is NULL".into(),
    })
}

fn decode_optional_timestamp(
    column: &'static str,
    col: &PgwireColumn,
    bytes: Option<&[u8]>,
) -> Result<Option<i64>, ImportRefusal> {
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    if matches!(col.type_oid, PG_OID_TRANSIT_JSON | PG_OID_TRANSIT_MSGPACK) {
        let value = decode_transit_cell(col, bytes)?;
        return match value {
            Value::Null => Ok(None),
            Value::Timestamp { value, unit, .. } => {
                let micros = unit.rescale_ticks(value, rtdb_value::logical::TimeUnit::Microsecond)
                    .map_err(|e| ImportRefusal::InvalidTimestamp {
                        column,
                        detail: e.to_string(),
                    })?;
                Ok(Some(micros))
            }
            other => Err(ImportRefusal::InvalidTimestamp {
                column,
                detail: format!("expected timestamp value, got {other:?}"),
            }),
        };
    }
    let text = std::str::from_utf8(bytes).map_err(|e| ImportRefusal::InvalidTimestamp {
        column,
        detail: format!("non-UTF-8 timestamp: {e}"),
    })?;
    let (micros, _) = parse_sql_timestamp_micros(text).map_err(|e| {
        ImportRefusal::InvalidTimestamp {
            column,
            detail: e.to_string(),
        }
    })?;
    Ok(Some(micros))
}

fn decode_transit_cell(col: &PgwireColumn, bytes: &[u8]) -> Result<Value, ImportRefusal> {
    match col.type_oid {
        PG_OID_TRANSIT_JSON => Ok(TransitCodec::decode_json(bytes)?),
        PG_OID_TRANSIT_MSGPACK => Ok(TransitCodec::decode_msgpack(bytes)?),
        _ => unreachable!(),
    }
}

fn decode_cell(col: &PgwireColumn, bytes: &[u8]) -> Result<Value, ImportRefusal> {
    if matches!(col.type_oid, PG_OID_TRANSIT_JSON | PG_OID_TRANSIT_MSGPACK) {
        return decode_transit_cell(col, bytes);
    }
    let text = std::str::from_utf8(bytes).map_err(|e| ImportRefusal::InvalidScalarCell {
        column: col.name.clone(),
        oid: col.type_oid,
        detail: format!("non-UTF-8 text cell: {e}"),
    })?;
    match col.type_oid {
        PG_OID_BOOL => match text {
            "t" | "true" | "TRUE" => Ok(Value::Bool(true)),
            "f" | "false" | "FALSE" => Ok(Value::Bool(false)),
            _ => Err(ImportRefusal::InvalidScalarCell {
                column: col.name.clone(),
                oid: col.type_oid,
                detail: format!("invalid bool '{text}'"),
            }),
        },
        PG_OID_INT2 | PG_OID_INT4 | PG_OID_INT8 => {
            let parsed = text.parse::<i64>().map_err(|e| ImportRefusal::InvalidScalarCell {
                column: col.name.clone(),
                oid: col.type_oid,
                detail: e.to_string(),
            })?;
            Ok(Value::I64(parsed))
        }
        PG_OID_FLOAT4 | PG_OID_FLOAT8 => {
            let parsed = text.parse::<f64>().map_err(|e| ImportRefusal::InvalidScalarCell {
                column: col.name.clone(),
                oid: col.type_oid,
                detail: e.to_string(),
            })?;
            Ok(Value::F64(parsed))
        }
        PG_OID_UUID => {
            let uuid = uuid::Uuid::parse_str(text).map_err(|e| ImportRefusal::InvalidScalarCell {
                column: col.name.clone(),
                oid: col.type_oid,
                detail: e.to_string(),
            })?;
            Ok(Value::Uuid(*uuid.as_bytes()))
        }
        PG_OID_TIMESTAMPTZ => {
            let (micros, tz) =
                parse_sql_timestamp_micros(text).map_err(|e| ImportRefusal::InvalidScalarCell {
                    column: col.name.clone(),
                    oid: col.type_oid,
                    detail: e.to_string(),
                })?;
            Ok(Value::Timestamp {
                value: micros,
                unit: rtdb_value::logical::TimeUnit::Microsecond,
                timezone: Some(tz.unwrap_or_else(|| "UTC".into())),
            })
        }
        // PG_OID_TEXT and any other text-formatted OID
        _ => Ok(Value::Utf8(text.to_owned())),
    }
}
