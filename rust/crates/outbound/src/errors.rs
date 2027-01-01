//! The codes this crate raises, each bound to its kind at declaration.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_w47_step;

use errors_w47_step::{Failure, Report};
use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub const TLS_CONFIG: Code = Code::new(
    "rtdb.outbound/tls-config",
    Kind::Fault(FaultKind::Internal),
);
pub const OUTBOUND_EGRESS: Code = Code::new(
    "rtdb/outbound-egress",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_HTTP: Code = Code::new(
    "rtdb/outbound-http",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TIMEOUT: Code = Code::new(
    "rtdb/outbound-timeout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TLS: Code = Code::new(
    "rtdb/outbound-tls",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TRANSPORT: Code = Code::new(
    "rtdb/outbound-transport",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

fn failure_kind(error: &bijection_outbound::Error) -> Failure {
    use bijection_outbound::Error;
    match error {
        Error::Denied => Failure::Denied,
        Error::Tls => Failure::Tls,
        Error::Invalid => Failure::Invalid,
        Error::TooLarge => Failure::TooLarge,
        Error::Grpc(_) | Error::Timeout | Error::Transport =>
            service_kind(error),
    }
}

fn service_kind(error: &bijection_outbound::Error) -> Failure {
    use bijection_outbound::Error;
    errors_w47_step::service_failure(matches!(error, Error::Grpc(_)), matches!(error, Error::Timeout))
}

pub(crate) fn outbound(error: bijection_outbound::Error) -> rtdb_value::error::Anomaly {
    let code = match errors_w47_step::classify(failure_kind(&error)) {
        Report::Egress => OUTBOUND_EGRESS,
        Report::Tls => OUTBOUND_TLS,
        Report::Http => OUTBOUND_HTTP,
        Report::Unavailable => OUTBOUND_TRANSPORT,
    };
    rtdb_value::error::Anomaly::from_code(code, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::{OUTBOUND_EGRESS, OUTBOUND_HTTP, OUTBOUND_TLS, OUTBOUND_TRANSPORT, outbound};
    use bijection_outbound::Error;

    #[test]
    fn provider_timeout_is_unavailable_but_request_errors_are_permanent() {
        for (error, code) in [
            (Error::Timeout, OUTBOUND_TRANSPORT),
            (Error::Transport, OUTBOUND_TRANSPORT),
            (Error::Invalid, OUTBOUND_HTTP),
            (Error::TooLarge, OUTBOUND_HTTP),
            (Error::Tls, OUTBOUND_TLS),
            (Error::Denied, OUTBOUND_EGRESS),
        ] {
            assert_eq!(outbound(error).code, code);
        }
    }
}
