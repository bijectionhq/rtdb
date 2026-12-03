//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_types::{Anomaly, AnomalyKind, OverloadCause};

use crate::proto::{
    Empty,
    refusal::{OverloadDimension, Overloaded, Reason},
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
            OverloadCause::UnannouncedBytes => Self::UnannouncedBytes,
            OverloadCause::CompactionBacklog => Self::CompactionBacklog,
            OverloadCause::IoLane => Self::IoLane,
        }
    }
}

/// The typed refusal for an anomaly a route raised before any effect: `Overloaded{dimension}` for
/// `rtdb/overloaded-<dimension>`, `Gone` for `rtdb/gone`, and `NotHolder` for a node without the
/// writer tenure. Any other anomaly is not one of these refusals.
pub fn anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Some(cause) = error.overload_cause() {
        return Some(Reason::Overloaded(Overloaded {
            dimension: OverloadDimension::from(cause).into(),
        }));
    }
    if error.is_gone() {
        return Some(Reason::Gone(Empty {}));
    }
    error
        .is(AnomalyKind::NoWriter)
        .then_some(Reason::NotHolder(Empty {}))
}

#[cfg(test)]
mod tests {
    use rtdb_types::AnomalyCategory;

    use super::*;

    #[test]
    fn adapter_refusals_name_the_overload_dimension_gone_and_not_holder() {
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
            Some(Reason::Gone(Empty {}))
        );
        let no_writer = Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "elsewhere")
            .with_kind(AnomalyKind::NoWriter);
        assert_eq!(
            anomaly_refusal(&no_writer),
            Some(Reason::NotHolder(Empty {}))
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
