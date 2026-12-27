use rtdb_value::error::Anomaly;

use super::{proto::{Empty, refusal::Reason}, status::{RefusalSite, routed_refusal}};

/// The adapter refusal for an anomaly a lifecycle request raised, chosen by its kind.
pub fn refusal(error: &Anomaly) -> Reason {
    routed_refusal(RefusalSite::Lifecycle, error)
}

pub fn unavailable() -> Reason {
    Reason::Unavailable(Empty {})
}

#[cfg(test)]
#[test]
fn a_keeper_scope_denial_is_unauthorized_on_the_wire_without_grant_root_evidence() {
    use prost::Message;
    use super::proto;

    let denied = refusal(&Anomaly::from_code(
        rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(), "A keeper refused the scope",
    ));
    assert_eq!(denied, Reason::Unauthorized(proto::refusal::Unauthorized::default()));
    let wire = proto::Refusal { reason: Some(denied), ..Default::default() };
    assert_eq!(wire.encode_to_vec(), [0x7a, 0x00]);
}
