//! PostgreSQL [`UpstreamReader`] implementation: from-start drop-own-slot + create with
//! `EXPORT_SNAPSHOT`, cursor resume with `confirmed_flush_lsn` check, pgoutput `Relation`/`Type`
//! and `XLogData` streaming, and sealed [`CommittedThrough`] acknowledgement (Pass F §3.1, §3.4,
//! M5, M10, M20, X12–X12'''''').

use std::collections::{BTreeMap, VecDeque};

use async_trait::async_trait;
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::{RawRecord, RecordOrigin};
use rtdb_source::{
    CommittedThrough, PgCredential, PgErrorInput, SourceFault, UpstreamEvent, UpstreamReader,
    classify_pg,
};
use rtdb_source_state::{
    Cursor, Frontier, FrontierFixed, Lane, LaneCursor, Mark, OwnedBinding, PgSite, Position,
    RtdbCheck, UpstreamId, UpstreamLease,
};
use rtdb_value::timestamp::Timestamp;

use crate::{
    PgColumnDef, PgRelation, PgSourceSettings, PgTuplePayload,
    decoder::PgCellFormat,
    wire::{PgConnection, format_lsn, parse_lsn},
};

const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

/// Passive Postgres reader owned by one `SourceSupervisor`. Holds no clock and no retry loop.
pub struct PgUpstreamReader {
    repl_conn: PgConnection,
    upstream: UpstreamId,
    frontier_fixed: Option<FrontierFixed>,
    settings: PgSourceSettings,
    is_cursor_binding: bool,
    relations: BTreeMap<u32, PgRelation>,
    types: BTreeMap<u32, (String, String)>,
    current_commit_lsn: u64,
    current_commit_time: Option<Timestamp>,
    queued: VecDeque<UpstreamEvent>,
}

impl PgUpstreamReader {
    pub async fn open(
        database_id: [u8; 16],
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &PgCredential,
        connector: &OutboundConnector,
    ) -> Result<Self, SourceFault> {
        let settings = PgSourceSettings::decode_and_validate(&binding.settings)?;
        let lease = binding
            .lease
            .clone()
            .unwrap_or_else(|| UpstreamLease::postgres_slot(database_id, 1));
        let is_cursor_binding = binding.frontier.is_some();

        let mut repl_conn = PgConnection::connect(credential, connector, true)
            .await
            .map_err(|e| classify_pg(PgSite::Session, e.input, is_cursor_binding))?;

        // Learn upstream identity via IDENTIFY_SYSTEM (D2).
        let id_rows = repl_conn
            .simple_query("IDENTIFY_SYSTEM")
            .await
            .map_err(|e| classify_pg(PgSite::Session, e.input, is_cursor_binding))?;
        let system_id = id_rows
            .first()
            .and_then(|r| r.cells.first())
            .and_then(|c| c.as_deref())
            .and_then(|b| std::str::from_utf8(b).ok())
            .ok_or_else(|| {
                classify_pg(
                    PgSite::Session,
                    PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                    is_cursor_binding,
                )
            })?
            .to_owned();
        let upstream = UpstreamId::postgres(system_id, &credential.database).map_err(|_| {
            classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                is_cursor_binding,
            )
        })?;

        if let Some(expected) = &binding.upstream
            && expected != &upstream
        {
            return Err(classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::UpstreamIdChanged),
                is_cursor_binding,
            ));
        }

        // Verify publication exists via catalog read (42704 -> MissingResource).
        let mut catalog_conn = PgConnection::connect(credential, connector, false)
            .await
            .map_err(|e| classify_pg(PgSite::Catalog, e.input, is_cursor_binding))?;
        let pub_sql = format!(
            "SELECT pubname FROM pg_publication WHERE pubname = '{}'",
            escape_sql_literal(&settings.publication)
        );
        let pub_rows = catalog_conn
            .simple_query(&pub_sql)
            .await
            .map_err(|e| classify_pg(PgSite::Catalog, e.input, is_cursor_binding))?;
        if pub_rows.is_empty() {
            return Err(classify_pg(
                PgSite::Catalog,
                PgErrorInput::sqlstate("42704").unwrap(),
                is_cursor_binding,
            ));
        }

        let (start_lsn, frontier_fixed, mut queued) = if !is_cursor_binding {
            // X12: from-start open drops its own lease slot (if present) before creating it.
            let drop_sql = format!(
                "SELECT pg_drop_replication_slot('{}')",
                escape_sql_literal(&lease.resource_name)
            );
            if let Err(err) = catalog_conn.simple_query(&drop_sql).await {
                let is_absent = matches!(err.input, PgErrorInput::SqlState(c) if &c == b"42704");
                if !is_absent {
                    return Err(classify_pg(PgSite::SlotDrop, err.input, false));
                }
            }

            let create_sql = format!(
                "CREATE_REPLICATION_SLOT \"{}\" LOGICAL pgoutput EXPORT_SNAPSHOT",
                escape_sql_ident(&lease.resource_name)
            );
            let slot_rows = repl_conn
                .simple_query(&create_sql)
                .await
                .map_err(|e| classify_pg(PgSite::SlotCreate, e.input, false))?;
            let consistent_lsn_str = slot_rows
                .first()
                .and_then(|r| r.cells.get(1))
                .and_then(|c| c.as_deref())
                .and_then(|b| std::str::from_utf8(b).ok())
                .ok_or_else(|| {
                    classify_pg(
                        PgSite::SlotCreate,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        false,
                    )
                })?;
            let consistent_lsn = parse_lsn(consistent_lsn_str).ok_or_else(|| {
                classify_pg(
                    PgSite::SlotCreate,
                    PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                    false,
                )
            })?;
            let frontier = Frontier::postgres(upstream.clone(), consistent_lsn).map_err(|_| {
                classify_pg(
                    PgSite::SlotCreate,
                    PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                    false,
                )
            })?;
            let ff = FrontierFixed::new(upstream.clone(), frontier).map_err(|_| {
                classify_pg(
                    PgSite::SlotCreate,
                    PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                    false,
                )
            })?;
            let mut q = VecDeque::new();
            q.push_back(UpstreamEvent::FrontierReady(ff.clone()));
            (consistent_lsn, Some(ff), q)
        } else {
            // Cursor rebind / resume: verify cursor is not below confirmed_flush_lsn (M20).
            let check_sql = format!(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '{}'",
                escape_sql_literal(&lease.resource_name)
            );
            let rows = catalog_conn
                .simple_query(&check_sql)
                .await
                .map_err(|e| classify_pg(PgSite::Catalog, e.input, true))?;
            if let Some(confirmed_lsn) = rows
                .first()
                .and_then(|r| r.cells.first())
                .and_then(|c| c.as_deref())
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(parse_lsn)
                && let Some(cur) = cursor
                && let LaneCursor::Through(mark) = cur.lane(Lane::Single)
                && mark.at < confirmed_lsn
            {
                return Err(classify_pg(
                    PgSite::SlotStartReplication,
                    PgErrorInput::Check(RtdbCheck::CursorBelowConfirmedFlush),
                    true,
                ));
            }
            let resume_lsn = cursor
                .and_then(|c| match c.lane(Lane::Single) {
                    LaneCursor::Through(m) => Some(m.at),
                    LaneCursor::Unread => None,
                })
                .unwrap_or(0);
            (resume_lsn, None, VecDeque::new())
        };

        catalog_conn.close().await;

        let start_cmd = format!(
            "START_REPLICATION SLOT \"{}\" LOGICAL {} (proto_version '1', publication_names '{}')",
            escape_sql_ident(&lease.resource_name),
            format_lsn(start_lsn),
            escape_sql_literal(&settings.publication)
        );
        repl_conn
            .start_copy_both(&start_cmd)
            .await
            .map_err(|e| classify_pg(PgSite::SlotStartReplication, e.input, is_cursor_binding))?;

        Ok(Self {
            repl_conn,
            upstream,
            frontier_fixed,
            settings,
            is_cursor_binding,
            relations: BTreeMap::new(),
            types: BTreeMap::new(),
            current_commit_lsn: start_lsn,
            current_commit_time: None,
            queued: {
                let _ = &mut queued;
                queued
            },
        })
    }

    fn parse_pgoutput(&mut self, data: &[u8]) -> Result<Option<UpstreamEvent>, SourceFault> {
        let Some((&tag, rest)) = data.split_first() else {
            return Ok(None);
        };
        match tag {
            b'B' => {
                // Begin: final_lsn (i64) + commit_time (i64 pg epoch micros) + xid (i32)
                if rest.len() < 20 {
                    return Err(classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    ));
                }
                let final_lsn = u64::from_be_bytes(rest[0..8].try_into().unwrap());
                let pg_ts = i64::from_be_bytes(rest[8..16].try_into().unwrap());
                self.current_commit_lsn = final_lsn;
                self.current_commit_time = Some(Timestamp(pg_ts.saturating_add(PG_EPOCH_UNIX_MICROS)));
                Ok(None)
            }
            b'Y' => {
                // Type: oid (u32) + namespace (cstring) + name (cstring)
                if rest.len() < 6 {
                    return Ok(None);
                }
                let oid = u32::from_be_bytes(rest[0..4].try_into().unwrap());
                let (ns, after_ns) = read_cstring(&rest[4..]).unwrap_or(("", &[]));
                let (name, _) = read_cstring(after_ns).unwrap_or(("", &[]));
                self.types.insert(oid, (ns.to_owned(), name.to_owned()));
                Ok(None)
            }
            b'R' => {
                // Relation: rel_id (u32) + ns (cstr) + name (cstr) + replica_id (u8) + ncols (i16) + cols
                let mut cur = rest;
                if cur.len() < 7 {
                    return Err(classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    ));
                }
                let rel_id = u32::from_be_bytes(cur[0..4].try_into().unwrap());
                cur = &cur[4..];
                let (schema, next) = read_cstring(cur).ok_or_else(|| {
                    classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    )
                })?;
                let (table, next) = read_cstring(next).ok_or_else(|| {
                    classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    )
                })?;
                if next.len() < 3 {
                    return Err(classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    ));
                }
                let ncols = i16::from_be_bytes(next[1..3].try_into().unwrap()).max(0) as usize;
                let mut col_cur = &next[3..];
                let mut columns = Vec::with_capacity(ncols);
                for _ in 0..ncols {
                    if col_cur.is_empty() {
                        break;
                    }
                    col_cur = &col_cur[1..]; // flags
                    let (col_name, after_name) = read_cstring(col_cur).ok_or_else(|| {
                        classify_pg(
                            PgSite::ReplicationStream,
                            PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                            self.is_cursor_binding,
                        )
                    })?;
                    if after_name.len() < 8 {
                        return Err(classify_pg(
                            PgSite::ReplicationStream,
                            PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                            self.is_cursor_binding,
                        ));
                    }
                    let type_oid = u32::from_be_bytes(after_name[0..4].try_into().unwrap());
                    col_cur = &after_name[8..]; // skip oid + atttypmod
                    let (type_schema, type_name) = self
                        .types
                        .get(&type_oid)
                        .cloned()
                        .unwrap_or_else(|| builtin_oid_type_name(type_oid));
                    columns.push(PgColumnDef {
                        name: col_name.to_owned(),
                        oid: type_oid,
                        type_schema,
                        type_name,
                        format: PgCellFormat::Text,
                    });
                }
                self.relations.insert(
                    rel_id,
                    PgRelation {
                        schema: schema.to_owned(),
                        table: table.to_owned(),
                        columns,
                    },
                );
                Ok(None)
            }
            b'I' | b'U' | b'D' => {
                if rest.len() < 5 {
                    return Err(classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    ));
                }
                let rel_id = u32::from_be_bytes(rest[0..4].try_into().unwrap());
                let Some(relation) = self.relations.get(&rel_id).cloned() else {
                    return Err(classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    ));
                };
                if self.settings.is_ignored(&relation.schema, &relation.table) {
                    return Ok(None);
                }
                let tuple_slice = match tag {
                    b'I' => &rest[5..], // skip 'N'
                    b'U' => {
                        let mut cur = &rest[4..];
                        if cur.first() == Some(&b'K') || cur.first() == Some(&b'O') {
                            let (_, after_old) = parse_tuple_data(&cur[1..]).ok_or_else(|| {
                                classify_pg(
                                    PgSite::ReplicationStream,
                                    PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                                    self.is_cursor_binding,
                                )
                            })?;
                            cur = after_old;
                        }
                        if cur.first() != Some(&b'N') {
                            return Err(classify_pg(
                                PgSite::ReplicationStream,
                                PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                                self.is_cursor_binding,
                            ));
                        }
                        &cur[1..]
                    }
                    b'D' => &rest[5..], // skip 'K' or 'O'
                    _ => unreachable!(),
                };
                let (cells, _) = parse_tuple_data(tuple_slice).ok_or_else(|| {
                    classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    )
                })?;
                let payload = serde_json::to_vec(&PgTuplePayload {
                    relation: relation.clone(),
                    cells,
                })
                .map_err(|_| {
                    classify_pg(
                        PgSite::ReplicationStream,
                        PgErrorInput::Check(RtdbCheck::InvalidWireFrame),
                        self.is_cursor_binding,
                    )
                })?;
                Ok(Some(UpstreamEvent::Record(RawRecord {
                    position: Position {
                        upstream: self.upstream.clone(),
                        lane: Lane::Single,
                        mark: Mark::stream(self.current_commit_lsn),
                    },
                    origin: RecordOrigin::Postgres {
                        schema: relation.schema,
                        table: relation.table,
                    },
                    timestamp: self.current_commit_time,
                    key: None,
                    value: Some(payload),
                    key_schema: None,
                    value_schema: None,
                    headers: Vec::new(),
                    is_delete: tag == b'D',
                })))
            }
            _ => Ok(None),
        }
    }
}

#[async_trait]
impl UpstreamReader for PgUpstreamReader {
    fn frontier_fixed(&self) -> Option<FrontierFixed> {
        self.frontier_fixed.clone()
    }

    async fn next(&mut self) -> Result<UpstreamEvent, SourceFault> {
        if let Some(ev) = self.queued.pop_front() {
            return Ok(ev);
        }
        loop {
            let Some(frame) = self
                .repl_conn
                .next_copy_data()
                .await
                .map_err(|e| classify_pg(PgSite::ReplicationStream, e.input, self.is_cursor_binding))?
            else {
                return Err(classify_pg(
                    PgSite::ReplicationStream,
                    PgErrorInput::Transport,
                    self.is_cursor_binding,
                ));
            };
            let Some((&kind, payload)) = frame.split_first() else {
                continue;
            };
            match kind {
                b'w' => {
                    // XLogData: wal_start (8) + wal_end (8) + server_time (8) + pgoutput payload
                    if payload.len() < 24 {
                        continue;
                    }
                    if let Some(ev) = self.parse_pgoutput(&payload[24..])? {
                        return Ok(ev);
                    }
                }
                b'k' => {
                    // PrimaryKeepalive: wal_end (8) + server_time (8) + reply_requested (1)
                    if payload.len() >= 17 {
                        let pg_ts = i64::from_be_bytes(payload[8..16].try_into().unwrap());
                        let ts = Timestamp(pg_ts.saturating_add(PG_EPOCH_UNIX_MICROS));
                        return Ok(UpstreamEvent::Keepalive {
                            upstream_time: Some(ts),
                        });
                    }
                }
                _ => {}
            }
        }
    }

    async fn acknowledge(&mut self, through: &CommittedThrough) -> Result<(), SourceFault> {
        let LaneCursor::Through(mark) = through.cursor().lane(Lane::Single) else {
            return Ok(());
        };
        self.repl_conn
            .send_standby_status_update(mark.at, 0, false)
            .await
            .map_err(|e| classify_pg(PgSite::ReplicationStream, e.input, self.is_cursor_binding))
    }

    async fn close(self: Box<Self>) {
        self.repl_conn.close().await;
    }
}

fn read_cstring(data: &[u8]) -> Option<(&str, &[u8])> {
    let nul = data.iter().position(|&b| b == 0)?;
    let s = std::str::from_utf8(&data[..nul]).ok()?;
    Some((s, &data[nul + 1..]))
}

fn parse_tuple_data(data: &[u8]) -> Option<(Vec<Option<Vec<u8>>>, &[u8])> {
    if data.len() < 2 {
        return None;
    }
    let count = i16::from_be_bytes(data[0..2].try_into().ok()?).max(0) as usize;
    let mut cur = &data[2..];
    let mut cells = Vec::with_capacity(count);
    for _ in 0..count {
        let (&tag, rest) = cur.split_first()?;
        match tag {
            b'n' | b'u' => {
                cells.push(None);
                cur = rest;
            }
            b't' | b'b' => {
                if rest.len() < 4 {
                    return None;
                }
                let len = i32::from_be_bytes(rest[0..4].try_into().ok()?);
                if len < 0 || rest.len() < 4 + len as usize {
                    return None;
                }
                cells.push(Some(rest[4..4 + len as usize].to_vec()));
                cur = &rest[4 + len as usize..];
            }
            _ => return None,
        }
    }
    Some((cells, cur))
}

fn builtin_oid_type_name(oid: u32) -> (String, String) {
    let name = match oid {
        16 => "bool",
        17 => "bytea",
        20 => "int8",
        21 => "int2",
        23 => "int4",
        25 => "text",
        114 => "json",
        700 => "float4",
        701 => "float8",
        1007 => "_int4",
        1009 => "_text",
        1016 => "_int8",
        1021 => "_float4",
        1022 => "_float8",
        1043 => "varchar",
        1082 => "date",
        1083 => "time",
        1114 => "timestamp",
        1184 => "timestamptz",
        1186 => "interval",
        1700 => "numeric",
        2950 => "uuid",
        3802 => "jsonb",
        3910 => "tstzrange",
        _ => return ("unknown".into(), format!("oid_{oid}")),
    };
    ("pg_catalog".into(), name.into())
}

pub(crate) fn escape_sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

pub(crate) fn escape_sql_ident(value: &str) -> String {
    value.replace('"', "\"\"")
}
