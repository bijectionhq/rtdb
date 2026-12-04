//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_types::{
    ADAPTER_FENCED, Anomaly, AnomalyCategory, AnomalyKind, ERASE_FAMILY_FORBIDDEN, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE,
    OverloadCause, PIN_CONFLICT, PIN_OUT_OF_WINDOW, UNKNOWN_TABLE,
};

use crate::proto::{
    Empty,
    refusal::{Fenced, GoneCause, OutOfWindow, OverloadDimension, Overloaded, Reason, Unsupported},
};

impl From<OverloadCause> for OverloadDimension {
    fn from(cause: OverloadCause) -> Self {
        match cause {
            OverloadCause::AwakeState => Self::AwakeState,
            OverloadCause::WakesInFlight => Self::WakesInFlight,
            OverloadCause::Forks => Self::Forks,
            OverloadCause::Connections => Self::Connections,
            OverloadCause::ShareStreams => Self::ShareStreams,
            OverloadCause::ShareBytes => Self::ShareBytes,
            OverloadCause::UnpublishedBytes => Self::UnpublishedBytes,
            OverloadCause::CompactionBacklog => Self::CompactionBacklog,
            OverloadCause::IoLane => Self::IoLane,
            OverloadCause::Erase => Self::Erase,
            OverloadCause::Pins => Self::Pins,
        }
    }
}

/// The typed refusal for an anomaly a route raised before any effect: `Overloaded{dimension}` for
/// `rtdb/overloaded-<dimension>`, `Gone` for `rtdb/gone`, `NotWriter` for a node without the writer
/// writer epoch, `Unsupported` for any unsupported anomaly, naming its `feature` context or else its code,
/// and `Fenced` for a superseded writer binding.
/// Routes also distinguish conflicting and expired retry keys, missing cut evidence and erase and pin refusals.
pub fn anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Some(cause) = error.overload_cause() {
        return Some(Reason::Overloaded(Overloaded {
            dimension: OverloadDimension::from(cause).into(),
        }));
    }
    if error.is_gone() {
        return Some(crate::gone(GoneCause::Unspecified));
    }
    if error.is(AnomalyKind::NoWriter) {
        return Some(Reason::NotWriter(Empty {}));
    }
    if error.category == AnomalyCategory::Unsupported {
        let feature = error
            .context
            .get("feature")
            .and_then(|feature| feature.as_str())
            .map_or_else(|| error.code.to_string(), str::to_owned);
        return Some(Reason::Unsupported(Unsupported { feature }));
    }
    match error.code.as_str() {
        ADAPTER_FENCED => Some(Reason::Fenced(Fenced {
            epoch: error.context.get("epoch").and_then(|epoch| epoch.as_u64()),
        })),
        UNKNOWN_TABLE => Some(Reason::UnknownTable(Empty {})),
        NOT_ERASABLE => Some(Reason::NotErasable(Empty {})),
        INVALID_PREDICATE => Some(Reason::InvalidPredicate(Empty {})),
        ERASE_FAMILY_FORBIDDEN => Some(Reason::Forbidden(Empty {})),
        "rtdb/idempotency-key" => Some(Reason::KeyConflict(Empty {})),
        KEY_EXPIRED => Some(Reason::KeyExpired(Empty {})),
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

#[cfg(test)]
mod tests {
    use rtdb_types::AnomalyCategory;

    use super::*;

    #[test]
    fn adapter_refusals_preserve_retry_conflict_and_missing_cut_evidence() {
        let conflict = Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-key", "");
        assert_eq!(
            anomaly_refusal(&conflict),
            Some(Reason::KeyConflict(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::new(AnomalyCategory::NotFound, KEY_EXPIRED, "")),
            Some(Reason::KeyExpired(Empty {}))
        );

        let missing = Anomaly::new(
            AnomalyCategory::NotFound,
            "rtdb.adapter/frame-unavailable",
            "",
        );
        assert_eq!(
            anomaly_refusal(&missing),
            Some(Reason::IncompleteHistory(Empty {}))
        );
    }

    #[test]
    fn adapter_refusals_name_the_overload_dimension_gone_and_not_writer() {
        for cause in OverloadCause::ALL {
            let dimension = OverloadDimension::from(cause);
            assert_ne!(dimension, OverloadDimension::Unspecified);
            assert_eq!(
                anomaly_refusal(&Anomaly::overloaded(cause)),
                Some(Reason::Overloaded(Overloaded {
                    dimension: dimension.into()
                }))
            );
            let name = dimension
                .as_str_name()
                .trim_start_matches("OVERLOAD_DIMENSION_");
            assert_eq!(
                cause.code(),
                format!(
                    "rtdb/overloaded-{}",
                    name.to_ascii_lowercase().replace('_', "-")
                )
            );
        }
        assert_eq!(
            anomaly_refusal(&Anomaly::gone("ended")),
            Some(crate::gone(GoneCause::Unspecified))
        );
        assert_eq!(
            anomaly_refusal(
                &Anomaly::unsupported("rtdb/erase-family", "later")
                    .with_context("feature", "erase.family".into())
            ),
            Some(Reason::Unsupported(Unsupported {
                feature: "erase.family".into()
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::new(AnomalyCategory::Forbidden, ERASE_FAMILY_FORBIDDEN, "")),
            Some(Reason::Forbidden(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::incorrect(PIN_OUT_OF_WINDOW, "")),
            Some(Reason::OutOfWindow(OutOfWindow {
                latest_until_micros: None
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::incorrect(PIN_CONFLICT, "")),
            Some(Reason::HoldConflict(Empty {}))
        );
        let no_writer = Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "elsewhere")
            .with_kind(AnomalyKind::NoWriter);
        assert_eq!(
            anomaly_refusal(&no_writer),
            Some(Reason::NotWriter(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/pipeline-full",
                ""
            )),
            None
        );
    }
}
