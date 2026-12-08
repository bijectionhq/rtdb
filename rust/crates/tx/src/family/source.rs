//! A source step's request as the tx outcome/retry family encodes it: the `rtdb.tx.SourceStep` and `rtdb.tx.IngestBatch`
//! messages its retry fingerprint and admission weight read. A step's source values travel in the source family's own
//! section encoding ([`SourceSection`]), so rtdb-source-state alone encodes them.

use rtdb_format::schema::Schema as _;
use rtdb_source_state::{Lane, Mark, Position, SourceSection, Tier, UpstreamId};
use rtdb_value::error::Result;

use super::{entity_id, fields, proto, table_ref};
use crate::ingest::{IngestBatch, QuarantineRow, SourceWrite};
use crate::request::SourceStep;

fn upstream(upstream: &UpstreamId) -> proto::UpstreamId {
    use proto::upstream_id::{Kafka, Kind, Postgres};
    proto::UpstreamId {
        kind: Some(match upstream {
            UpstreamId::Postgres { system_id, database } => Kind::Postgres(Postgres {
                system_id: Some(system_id.clone()), database: Some(database.clone()),
            }),
            UpstreamId::Kafka { cluster_id, topic_id } => Kind::Kafka(Kafka {
                cluster_id: Some(cluster_id.clone()), topic_id: Some(topic_id.clone()),
            }),
        }),
    }
}

fn lane(lane: Lane) -> proto::SourceLane {
    use proto::source_lane::Kind;
    proto::SourceLane {
        kind: Some(match lane {
            Lane::Single => Kind::Single(proto::Empty {}),
            Lane::Partition(partition) => Kind::Partition(partition),
        }),
    }
}

fn mark(mark: Mark) -> proto::SourceMark {
    use proto::source_mark::Tier as ProtoTier;
    proto::SourceMark {
        at: Some(mark.at),
        tier: Some(match mark.tier {
            Tier::Snapshot(sequence) => ProtoTier::Snapshot(sequence),
            Tier::Stream => ProtoTier::Stream(proto::Empty {}),
        }),
    }
}

fn position(position: &Position) -> proto::SourcePosition {
    proto::SourcePosition {
        upstream: Some(upstream(&position.upstream)),
        lane: Some(lane(position.lane)),
        mark: Some(mark(position.mark)),
    }
}

pub(crate) fn source_write(write: &SourceWrite) -> proto::SourceWrite {
    use proto::source_write::{Delete, Kind, Put};
    proto::SourceWrite {
        kind: Some(match write {
            SourceWrite::Put { table, id, doc, valid_from, valid_to } => Kind::Put(Put {
                table: Some(table_ref(table)),
                id: Some(entity_id(id)),
                doc: Some(fields(doc)),
                valid_from: Some(valid_from.0),
                valid_to: valid_to.map(|time| time.0),
            }),
            SourceWrite::Delete { table, id, valid_from, valid_to } => Kind::Delete(Delete {
                table: Some(table_ref(table)),
                id: Some(entity_id(id)),
                valid_from: Some(valid_from.0),
                valid_to: valid_to.map(|time| time.0),
            }),
        }),
    }
}

fn quarantine(row: &QuarantineRow) -> proto::QuarantineRow {
    proto::QuarantineRow {
        upstream: Some(upstream(&row.upstream)),
        lane: Some(lane(row.lane)),
        mark: Some(mark(row.mark)),
        refusal_code: Some(row.refusal_code.as_code().to_owned()),
        field_path: row.field_path.clone(),
        target_table: row.target_table.as_ref().map(table_ref),
        upstream_type: row.upstream_type.clone(),
    }
}

/// `batch` as its retry fingerprint reads it.
pub(crate) fn ingest_batch(batch: &IngestBatch) -> Result<proto::IngestBatch> {
    Ok(proto::IngestBatch {
        advance: Some(SourceSection::Advance {
            bound_at: batch.bound_at,
            end: batch.end.clone(),
            frontier_fixed: batch.frontier_fixed.clone(),
            reinstated: Vec::new(),
        }.encode()?),
        rows: batch.rows.iter().map(|row| proto::IngestRow {
            position: Some(position(&row.position)),
            write: Some(source_write(&row.write)),
        }).collect(),
        quarantine: batch.quarantine.iter().map(quarantine).collect(),
    })
}

/// `step` as its retry fingerprint and admission weight read it.
pub(crate) fn source_step(step: &SourceStep) -> Result<proto::SourceStep> {
    use proto::source_step::{Bind, Ingest, Kind};
    let kind = match step {
        SourceStep::Bind {
            retry_key: _,
            owner,
            kind,
            settings,
            credential,
            decode_env,
            mapper,
            refusal_policy,
            cursor,
            frontier,
            upstream,
            from_start,
        } => Kind::Bind(Bind {
            owner: Some(owner.to_vec()),
            section: Some(SourceSection::Bind {
                kind: *kind,
                settings: settings.clone(),
                credential: credential.clone(),
                decode_env: decode_env.clone(),
                mapper: mapper.clone(),
                refusal_policy: *refusal_policy,
                cursor: cursor.clone(),
                frontier: frontier.clone(),
                upstream: upstream.clone(),
                from_start: *from_start,
            }.encode()?),
        }),
        SourceStep::Unbind { .. } => Kind::Unbind(proto::Empty {}),
        SourceStep::Restart { bound_at } => Kind::Restart(*bound_at),
        SourceStep::Halt { bound_at, reason } => Kind::Halt(SourceSection::Halt { bound_at: *bound_at, reason: reason.clone() }.encode()?),
        SourceStep::LeaseReleased { generation } => Kind::LeaseReleased(*generation),
        SourceStep::Ingest(ingest) => Kind::Ingest(Ingest {
            advance: Some(SourceSection::Advance {
                bound_at: ingest.bound_at,
                end: ingest.end.clone(),
                frontier_fixed: ingest.frontier_fixed.clone(),
                reinstated: ingest.reinstated.clone(),
            }.encode()?),
            rows: ingest.rows.iter().map(source_write).collect(),
        }),
    };
    Ok(proto::SourceStep { kind: Some(kind) })
}

#[cfg(test)]
mod tests {
    use prost::Message as _;

    use super::*;

    #[test]
    fn a_step_s_fingerprint_digests_its_message_and_its_weight_is_the_message_s_length() {
        let restart = |bound_at| SourceStep::Restart { bound_at };
        let first = restart(1).retry().unwrap();
        assert_eq!(first.fingerprint, restart(1).retry().unwrap().fingerprint, "a step has one fingerprint");
        assert_ne!(first.fingerprint, restart(2).retry().unwrap().fingerprint);
        assert_ne!(
            SourceStep::LeaseReleased { generation: 1 }.retry().unwrap().fingerprint,
            first.fingerprint,
            "kinds with equal payloads stay distinct",
        );
        let step = restart(300);
        assert_eq!(step.admission_bytes().unwrap(), source_step(&step).unwrap().encode_to_vec().len() as u64);
        let decoded = proto::SourceStep::decode(source_step(&step).unwrap().encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.kind, Some(proto::source_step::Kind::Restart(300)));
    }
}
