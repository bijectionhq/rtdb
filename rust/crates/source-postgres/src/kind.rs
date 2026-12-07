//! Passive [`PostgresSourceKind`] implementing `rtdb-source::SourceKind` (Pass F §2, §3.1,
//! §3.4, M9, M20, M21, X7-r, X12–X12'''''').

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_effects::Monotonic;
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::{DecodeContext, Decoder};
use rtdb_source::{
    LeaseReleaseOutcome, PgErrorInput, ProbeOutcome, SourceFault, SourceKind, TypedCredential,
    UpstreamOutage, UpstreamReader, classify_pg, pg_outage,
};
use rtdb_source_state::{
    Cursor, Evidence, EvidenceDetail, Lane, LaneCursor, OwnedBinding, PgSite, RtdbCheck,
    SourceKindId, UpstreamLease,
};

use crate::{
    PgRowDecoder, PgSourceSettings,
    reader::{PgUpstreamReader, escape_sql_literal},
    wire::{PgConnection, parse_lsn},
};

const PEEK_LIMIT: usize = 64;

/// Passive PostgreSQL source kind registered in `SourceKinds` under `SourceKindId::Postgres`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PostgresSourceKind;

#[async_trait]
impl SourceKind for PostgresSourceKind {
    fn id(&self) -> SourceKindId {
        SourceKindId::Postgres
    }

    /// Postgres exported snapshots die with the session that exported them (M9).
    fn snapshot_resumable(&self) -> bool {
        false
    }

    fn validate_settings(&self, settings: &[u8]) -> Result<(), SourceFault> {
        PgSourceSettings::decode_and_validate(settings).map(|_| ())
    }

    fn build_decoder(&self, binding: &OwnedBinding) -> Result<Box<dyn Decoder>, SourceFault> {
        let ctx = DecodeContext::from_environment(&binding.decode_env).map_err(|_| {
            classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::InvalidSettings),
                binding.frontier.is_some(),
            )
        })?;
        Ok(Box::new(PgRowDecoder::new(ctx)))
    }

    async fn open(
        &self,
        database_id: [u8; 16],
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        _clock: &Arc<dyn Monotonic>,
    ) -> Result<Box<dyn UpstreamReader>, SourceFault> {
        let TypedCredential::Postgres(pg_cred) = credential else {
            return Err(classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::InvalidCredential),
                binding.frontier.is_some(),
            ));
        };
        let reader =
            PgUpstreamReader::open(database_id, binding, cursor, pg_cred, connector).await?;
        Ok(Box::new(reader))
    }

    /// Stateless peek-based probe (Pass F §3.1, M21, X12, X12', X12'', X12''', X12'''', X12-o).
    ///
    /// Reached ONLY through `SourceKinds::probe`, which already answered `Pending` without calling
    /// here if the binding owes a snapshot!
    /// - Peeks the binding's own derived inactive slot above `through`.
    /// - Saturated peek whose changes are all `<= through` answers `Pending`.
    /// - Fails the due attempt ONLY when `pg_outage(site, code)` returns `Some(UpstreamOutage)`.
    /// - Every other refusal (`55006`, `42704`, `42501`, `55000`, `XX000`, `42P01`, `58P01`, etc.)
    ///   answers `Ok(ProbeOutcome::Pending)` so the woken supervisor meets it at its own site.
    async fn probe(
        &self,
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        _clock: &Arc<dyn Monotonic>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
        let TypedCredential::Postgres(pg_cred) = credential else {
            return Ok(ProbeOutcome::Pending);
        };
        let Ok(settings) = PgSourceSettings::decode_and_validate(&binding.settings) else {
            return Ok(ProbeOutcome::Pending);
        };
        let Some(lease) = &binding.lease else {
            return Ok(ProbeOutcome::Pending);
        };
        let through_lsn = cursor.and_then(|c| match c.lane(Lane::Single) {
            LaneCursor::Through(m) => Some(m.at),
            LaneCursor::Unread => None,
        });

        let mut conn = match PgConnection::connect(pg_cred, connector, false).await {
            Ok(conn) => conn,
            Err(err) => {
                return match pg_outage(PgSite::Session, err.input) {
                    Some(outage) => Err(outage),
                    None => Ok(ProbeOutcome::Pending),
                };
            }
        };

        let peek_sql = format!(
            "SELECT lsn::text FROM pg_logical_slot_peek_binary_changes('{}', NULL, {}, 'proto_version', '1', 'publication_names', '{}')",
            escape_sql_literal(&lease.resource_name),
            PEEK_LIMIT,
            escape_sql_literal(&settings.publication)
        );
        let result = conn.simple_query(&peek_sql).await;
        conn.close().await;

        match result {
            Ok(rows) => {
                let any_above = rows.iter().any(|row| {
                    row.cells
                        .first()
                        .and_then(|c| c.as_deref())
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(parse_lsn)
                        .is_some_and(|lsn| through_lsn.is_none_or(|t| lsn > t))
                });
                let saturated = rows.len() >= PEEK_LIMIT;
                if any_above || saturated {
                    Ok(ProbeOutcome::Pending)
                } else {
                    Ok(ProbeOutcome::Quiet)
                }
            }
            Err(err) => match pg_outage(PgSite::SlotPeek, err.input) {
                Some(outage) => Err(outage),
                None => Ok(ProbeOutcome::Pending),
            },
        }
    }

    /// Releases a superseded or dropped Postgres replication slot (cross-pass X7-r, X7-r', X12).
    /// - Absent slot (`42704`) -> `AlreadyGone` (`Done`).
    /// - Held slot (`55006`) -> `StillHeld` (failed due attempt under Pass C T34 backoff).
    /// - Outage -> `Err(UpstreamOutage)`.
    async fn release(
        &self,
        lease: &UpstreamLease,
        credential: &TypedCredential,
        connector: &OutboundConnector,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        let TypedCredential::Postgres(pg_cred) = credential else {
            return Ok(LeaseReleaseOutcome::StillHeld(Evidence::pg(
                PgSite::SlotDrop,
                EvidenceDetail::Check(RtdbCheck::InvalidCredential),
            )));
        };
        let mut conn = match PgConnection::connect(pg_cred, connector, false).await {
            Ok(conn) => conn,
            Err(err) => {
                return match pg_outage(PgSite::Session, err.input) {
                    Some(outage) => Err(outage),
                    None => Ok(LeaseReleaseOutcome::StillHeld(Evidence::pg(
                        PgSite::Session,
                        match err.input {
                            PgErrorInput::Transport => EvidenceDetail::Transport,
                            PgErrorInput::SqlState(c) => EvidenceDetail::SqlState(c),
                            PgErrorInput::Check(c) => EvidenceDetail::Check(c),
                        },
                    ))),
                };
            }
        };
        let sql = format!(
            "SELECT pg_drop_replication_slot('{}')",
            escape_sql_literal(&lease.resource_name)
        );
        let result = conn.simple_query(&sql).await;
        conn.close().await;

        match result {
            Ok(_) => Ok(LeaseReleaseOutcome::Released),
            Err(err) => {
                if matches!(err.input, PgErrorInput::SqlState(c) if &c == b"42704") {
                    return Ok(LeaseReleaseOutcome::AlreadyGone);
                }
                if let Some(outage) = pg_outage(PgSite::SlotDrop, err.input) {
                    return Err(outage);
                }
                let detail = match err.input {
                    PgErrorInput::Transport => EvidenceDetail::Transport,
                    PgErrorInput::SqlState(c) => EvidenceDetail::SqlState(c),
                    PgErrorInput::Check(c) => EvidenceDetail::Check(c),
                };
                Ok(LeaseReleaseOutcome::StillHeld(Evidence::pg(
                    PgSite::SlotDrop,
                    detail,
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_kind_reports_unresumable_snapshot_and_validates_settings() {
        let kind = PostgresSourceKind;
        assert_eq!(kind.id(), SourceKindId::Postgres);
        assert!(!kind.snapshot_resumable());
        assert!(kind.validate_settings(br#"{"publication":"my_pub"}"#).is_ok());
        assert!(kind.validate_settings(br#"{"publication":""}"#).is_err());
    }
}
