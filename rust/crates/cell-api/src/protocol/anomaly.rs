//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_value::error::{ADAPTER_FENCED, Anomaly, AnomalyCategory, ConflictKind, Kind, Overload, RouteRefusal, ERASE_FAMILY_FORBIDDEN, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE, PIN_CONFLICT, PIN_OUT_OF_WINDOW, UNKNOWN_TABLE, WRITER_EPOCH_STALE, WRITER_QUARANTINED};

use crate::protocol::proto::{
    Cut, Empty, ScopeRef, ServingScope, SuspensionIdentity,
    refusal::{
        Fenced, Gone, GoneCause, HeadMoved, LimitExceeded, LimitKind, OutOfWindow,
        OverloadDimension, Overloaded, Reason, Rescope, Suspended, Undone, Unsupported,
        WriterEpochStale,
    },
};

fn overload_dimension(error: &Anomaly) -> Option<OverloadDimension> {
    Some(match error.overload()? {
        Overload::AwakeState => OverloadDimension::AwakeState,
        Overload::WakesInFlight => OverloadDimension::WakesInFlight,
        Overload::Forks => OverloadDimension::Forks,
        Overload::Connections => OverloadDimension::Connections,
        Overload::ShareStreams => OverloadDimension::ShareStreams,
        Overload::ShareBytes => OverloadDimension::ShareBytes,
        Overload::UnpublishedBytes => OverloadDimension::UnpublishedBytes,
        Overload::CompactionBacklog => OverloadDimension::CompactionBacklog,
        Overload::IoLane => OverloadDimension::IoLane,
        Overload::Erase => OverloadDimension::Erase,
        Overload::Pins => OverloadDimension::Pins,
        Overload::WatchSessionBytes => OverloadDimension::WatchSessionBytes,
        Overload::ChangeFeedBytes => OverloadDimension::ChangeFeedBytes,
    })
}

/// The typed refusal for an anomaly a route raised before any effect: `Overloaded{dimension}` for an
/// overload, naming the dimension its kind carries, `Gone` for `rtdb/gone`, `NotWriter` for a node without the writer
/// writer epoch, `Unsupported` for any unsupported anomaly, naming its `feature` context or else its code,
/// and `Fenced` for a superseded writer binding.
/// Routes also distinguish conflicting and expired retry keys, missing cut evidence and erase and pin refusals.
pub fn anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Some(dimension) = overload_dimension(error) {
        return Some(Reason::Overloaded(Overloaded {
            dimension: dimension.into(),
        }));
    }
    if error.is_gone() {
        let cause = match error.context.get("cause").and_then(|cause| cause.as_str()) {
            Some("ended") => GoneCause::Ended,
            Some("moved") => GoneCause::Moved,
            _ => GoneCause::Unspecified,
        };
        let rescope = (cause == GoneCause::Moved)
            .then(|| error.context.get("pool").and_then(|pool| pool.as_str()))
            .flatten()
            .map(|pool| Rescope { pool: Some(pool.to_owned()), database_id: None, surviving_prefix: None });
        return Some(Reason::Gone(Gone {
            cause: cause.into(),
            rescope,
            current_scope: serving_scope(error),
        }));
    }
    if error.is(&Kind::Route(RouteRefusal::NoWriter)) {
        return Some(Reason::NotWriter(Empty {}));
    }
    if error.category() == AnomalyCategory::Unsupported {
        let feature = error
            .context
            .get("feature")
            .and_then(|feature| feature.as_str())
            .map_or_else(|| error.code.to_string(), str::to_owned);
        return Some(Reason::Unsupported(Unsupported { feature }));
    }
    match error.kind {
        // A refusal relayed by its kind alone names no scope.
        Kind::Conflict(ConflictKind::Suspended) => return Some(suspended(error).unwrap_or_else(|| Reason::Suspended(Suspended::default()))),
        Kind::Conflict(ConflictKind::HeadMoved) => return head_moved(error),
        Kind::Conflict(ConflictKind::CutUndone) => return cut_undone(error),
        Kind::Conflict(ConflictKind::KeyConflict) => return Some(Reason::KeyConflict(Empty {})),
        _ => {}
    }
    match error.code.as_str() {
        ADAPTER_FENCED => Some(Reason::Fenced(Fenced {
            epoch: error.context.get("epoch").and_then(|epoch| epoch.as_u64()),
        })),
        WRITER_EPOCH_STALE => Some(Reason::WriterEpochStale(WriterEpochStale { current_scope: serving_scope(error) })),
        WRITER_QUARANTINED => Some(Reason::WriterQuarantined(Empty {})),
        UNKNOWN_TABLE => Some(Reason::UnknownTable(Empty {})),
        NOT_ERASABLE => Some(Reason::NotErasable(Empty {})),
        INVALID_PREDICATE => Some(Reason::InvalidPredicate(Empty {})),
        "rtdb.auth/workload-grant" => Some(Reason::Unauthorized(Empty {})),
        ERASE_FAMILY_FORBIDDEN => Some(Reason::Forbidden(Empty {})),
        "rtdb/idempotency-key" => Some(Reason::KeyConflict(Empty {})),
        KEY_EXPIRED => Some(Reason::KeyExpired(Empty {})),
        "rtdb.multi/drop-caller-label" => Some(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::CallerLabelBytes.into(),
            limit: Some(rtdb_cell::records::MAX_DROP_CALLER_LABEL_BYTES as u64),
        })),
        "rtdb.adapter/row-deadline-edit" => Some(match error.context.get("kind").and_then(|kind| kind.as_str()) {
            Some("limit") => Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::RowDeadlines.into(),
                limit: Some(rtdb_log::deadline::row::MAX_ROW_DEADLINES as u64),
            }),
            _ => Reason::InvalidRequest(Empty {}),
        }),
        "rtdb.adapter/frame-unavailable" => Some(Reason::IncompleteHistory(Empty {})),
        PIN_CONFLICT => Some(Reason::HoldConflict(Empty {})),
        PIN_OUT_OF_WINDOW => Some(Reason::OutOfWindow(OutOfWindow {
            latest_until_micros: error
                .context
                .get("latest-until")
                .and_then(|until| until.as_i64()),
        })),
        _ => None,
    }
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 { return None; }
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok()).collect()
}

fn serving_scope(error: &Anomaly) -> Option<ServingScope> {
    let database = decode_hex(error.context.get("database")?.as_str()?)?;
    if database.len() != 16 { return None; }
    let reference = ScopeRef { database_id: database.into(), writer_epoch: error.context.get("writer-epoch")?.as_u64()? };
    let pool = error.context.get("pool")?.as_str()?;
    let cell = error.context.get("cell")?.as_str()?;
    Some(ServingScope::placed(reference, pool, cell))
}

fn head_moved(error: &Anomaly) -> Option<Reason> {
    let database = decode_hex(error.context.get("database")?.as_str()?)?;
    if database.len() != 16 { return None; }
    let position = error.context.get("head-position")?.as_u64()?;
    let time_micros = error.context.get("head-time").and_then(|time| time.as_i64());
    let head_version = error.context.get("head-version").and_then(|version| version.as_u64()).unwrap_or(0);
    let held = error.context.get("suspension-retry-key").and_then(|key| key.as_str()).and_then(decode_hex)
        .and_then(|retry_key| Some(SuspensionIdentity { retry_key: retry_key.into(), scope: Some(serving_scope(error)?) }));
    Some(Reason::HeadMoved(HeadMoved {
        head: Some(Cut { database_id: database.into(), position, time_micros }),
        head_version,
        held,
    }))
}

fn suspended(error: &Anomaly) -> Option<Reason> {
    let scope = serving_scope(error)?;
    let reference = scope.r#ref.as_ref()?;
    let fence_cut = error.context.get("fence-position").and_then(|position| position.as_u64()).map(|position| Cut {
        database_id: reference.database_id.clone(),
        position,
        time_micros: error.context.get("fence-time").and_then(|time| time.as_i64()),
    });
    Some(Reason::Suspended(Suspended { scope: Some(scope), fence_cut }))
}

fn cut_undone(error: &Anomaly) -> Option<Reason> {
    let database = decode_hex(error.context.get("database")?.as_str()?)?;
    if database.len() != 16 { return None; }
    let restored_marker = error.context.get("restored-marker")?.as_u64()?;
    let cap = error.context.get("cap-position")?.as_u64()?;
    let cap_time = (cap > 0)
        .then(|| error.context.get("cap-time").and_then(|time| time.as_i64()))
        .flatten();
    let database_id: bytes::Bytes = database.into();
    Some(Reason::Undone(Undone {
        restored_marker: Some(Cut { database_id: database_id.clone(), position: restored_marker, time_micros: cap_time }),
        cap: Some(Cut { database_id, position: cap, time_micros: cap_time }),
    }))
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::AnomalyCategory;

    use super::*;
    const DROP_CALLER_LABEL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.multi/drop-caller-label", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    const ERASE_FAMILY: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/erase-family", rtdb_value::error::Kind::Unsupported);
    const ERASE_FAMILY_FORBIDDEN_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/erase-family-forbidden", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
    const FRAME_UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.adapter/frame-unavailable", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));
    const IDEMPOTENCY_KEY: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/idempotency-key", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict));
    const IDEMPOTENCY_KEY_EXPIRED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/idempotency-key-expired", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));
    const NO_WRITER: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/no-writer", rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::NoWriter));
    const PIN_CONFLICT_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/pin-conflict", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    const PIN_OUT_OF_WINDOW_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/pin-out-of-window", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    const PIPELINE_FULL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/pipeline-full", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy));
    const ROW_DEADLINE_EDIT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.adapter/row-deadline-edit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    const WRITER_QUARANTINED_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/writer-quarantined", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict));

    #[test]
    fn quarantine_has_its_own_definite_refusal() {
        let error = Anomaly::from_code(WRITER_QUARANTINED_2, "quarantined");
        assert_eq!(anomaly_refusal(&error), Some(Reason::WriterQuarantined(Empty {})));
    }

    #[test]
    fn cut_undone_anomaly_maps_to_typed_undone_refusal() {
        let database = [9; 16];
        let error = Anomaly::cut_undone(database, 12, 5, Some(500));
        let id = bytes::Bytes::copy_from_slice(&database);
        assert_eq!(anomaly_refusal(&error), Some(Reason::Undone(Undone {
            restored_marker: Some(Cut { database_id: id.clone(), position: 12, time_micros: Some(500) }),
            cap: Some(Cut { database_id: id.clone(), position: 5, time_micros: Some(500) }),
        })));
        let at_genesis = Anomaly::cut_undone(database, 7, 0, Some(999));
        assert_eq!(anomaly_refusal(&at_genesis), Some(Reason::Undone(Undone {
            restored_marker: Some(Cut { database_id: id.clone(), position: 7, time_micros: None }),
            cap: Some(Cut { database_id: id, position: 0, time_micros: None }),
        })));
    }

    #[test]
    fn adapter_refusals_preserve_retry_conflict_and_missing_cut_evidence() {
        let conflict = Anomaly::from_code(IDEMPOTENCY_KEY, "");
        assert_eq!(
            anomaly_refusal(&conflict),
            Some(Reason::KeyConflict(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(IDEMPOTENCY_KEY_EXPIRED, "")),
            Some(Reason::KeyExpired(Empty {}))
        );

        let missing = Anomaly::from_code(FRAME_UNAVAILABLE, "");
        assert_eq!(
            anomaly_refusal(&missing),
            Some(Reason::IncompleteHistory(Empty {}))
        );
    }

    #[test]
    fn a_suspended_anomaly_names_its_scope_and_its_fence_once_decided() {
        let database = [7; 16];
        let suspended = |fence| Anomaly::suspended(database, 9, fence)
            .with_context("pool", "p".into()).with_context("cell", "c".into());
        let decided = suspended(Some((40, Some(4_000))));
        assert_eq!(anomaly_refusal(&decided), Some(Reason::Suspended(Suspended {
            scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
            fence_cut: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 40, time_micros: Some(4_000) }),
        })));
        let deciding = suspended(None);
        let Some(Reason::Suspended(undecided)) = anomaly_refusal(&deciding) else { panic!("a suspension being decided is Suspended") };
        assert_eq!(undecided.fence_cut, None, "no fence before the suspension is decided");
        let unfenced_genesis = suspended(Some((0, None)));
        let Some(Reason::Suspended(at_zero)) = anomaly_refusal(&unfenced_genesis) else { panic!("Suspended") };
        assert_eq!(at_zero.fence_cut.map(|cut| (cut.position, cut.time_micros)), Some((0, None)));
    }

    #[test]
    fn a_head_moved_anomaly_carries_cut_version_and_suspension_identity() {
        let database = [7; 16];
        let moved = Anomaly::head_moved(database, 12, Some(1_200), 15, Some((9, &[3; 16], "p", "c")));
        assert_eq!(anomaly_refusal(&moved), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 12, time_micros: Some(1_200) }),
            head_version: 15,
            held: Some(SuspensionIdentity {
                retry_key: bytes::Bytes::from_static(&[3; 16]),
                scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
            }),
        })));
        let unsuspended = Anomaly::head_moved(database, 0, None, 2, None);
        assert_eq!(anomaly_refusal(&unsuspended), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 0, time_micros: None }),
            head_version: 2,
            held: None,
        })));
        assert_eq!(anomaly_refusal(&Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "raw log refusal")), None);
    }

    #[test]
    fn adapter_refusals_name_the_overload_dimension_gone_and_not_writer() {
        for (overload, dimension) in [
            (Overload::AwakeState, OverloadDimension::AwakeState),
            (Overload::WakesInFlight, OverloadDimension::WakesInFlight),
            (Overload::Forks, OverloadDimension::Forks),
            (Overload::Connections, OverloadDimension::Connections),
            (Overload::ShareStreams, OverloadDimension::ShareStreams),
            (Overload::ShareBytes, OverloadDimension::ShareBytes),
            (Overload::UnpublishedBytes, OverloadDimension::UnpublishedBytes),
            (Overload::CompactionBacklog, OverloadDimension::CompactionBacklog),
            (Overload::IoLane, OverloadDimension::IoLane),
            (Overload::Erase, OverloadDimension::Erase),
            (Overload::Pins, OverloadDimension::Pins),
            (Overload::WatchSessionBytes, OverloadDimension::WatchSessionBytes),
            (Overload::ChangeFeedBytes, OverloadDimension::ChangeFeedBytes),
        ] {
            assert_ne!(dimension, OverloadDimension::Unspecified);
            assert_eq!(
                anomaly_refusal(&Anomaly::overloaded(overload, "full")),
                Some(Reason::Overloaded(Overloaded {
                    dimension: dimension.into()
                }))
            );
            assert_eq!(
                anomaly_refusal(&Anomaly {
                    kind: Kind::Busy(rtdb_value::error::BusyKind::Busy),
                    code: overload.code().into(),
                    message: Some("busy, not an overload".into()),
                    context: Default::default(),
                    diagnostics: Default::default(),
                }),
                None
            );
            let name = dimension
                .as_str_name()
                .trim_start_matches("OVERLOAD_DIMENSION_");
            assert_eq!(
                overload.code(),
                format!(
                    "rtdb/overloaded-{}",
                    name.to_ascii_lowercase().replace('_', "-")
                )
            );
        }
        assert_eq!(
            anomaly_refusal(&Anomaly::gone("ended")),
            Some(crate::protocol::gone(GoneCause::Unspecified))
        );
        assert_eq!(
            anomaly_refusal(
                &Anomaly::gone("moved")
                    .with_context("cause", "moved".into())
                    .with_context("pool", "b".into())
            ),
            Some(Reason::Gone(Gone {
                cause: GoneCause::Moved.into(),
                rescope: Some(Rescope { pool: Some("b".into()), database_id: None, surviving_prefix: None }),
                current_scope: None,
            }))
        );
        assert_eq!(
            anomaly_refusal(
                &Anomaly::from_code(ERASE_FAMILY, "later")
                    .with_context("feature", "erase.family".into())
            ),
            Some(Reason::Unsupported(Unsupported {
                feature: "erase.family".into()
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ERASE_FAMILY_FORBIDDEN_2, "")),
            Some(Reason::Forbidden(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIN_OUT_OF_WINDOW_2, "")),
            Some(Reason::OutOfWindow(OutOfWindow {
                latest_until_micros: None
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIN_CONFLICT_2, "")),
            Some(Reason::HoldConflict(Empty {}))
        );
        let no_writer = Anomaly::from_code(NO_WRITER, "elsewhere");
        assert_eq!(
            anomaly_refusal(&no_writer),
            Some(Reason::NotWriter(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIPELINE_FULL, "")),
            None
        );
    }

    #[test]
    fn limit_anomalies_produce_typed_limit_exceeded_instead_of_unsupported_strings() {
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(DROP_CALLER_LABEL, "too long")),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::CallerLabelBytes.into(),
                limit: Some(256),
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ROW_DEADLINE_EDIT, "limit").with_context("kind", "limit".into())),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::RowDeadlines.into(),
                limit: Some(8),
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ROW_DEADLINE_EDIT, "stale")),
            Some(Reason::InvalidRequest(Empty {}))
        );
    }
}
