//! Gateway handoff framing (`rtdb.gateway.v1`) and sealed [`PgHandoff`] state.
//!
//! On a gateway listener only, one reserved pgwire tag (`GATEWAY_SESSION_STATE_TAG`)
//! carries `rtdb.gateway.v1.NodeFrame` (node -> gateway: `State`, `AnswerDeadline`)
//! and `rtdb.gateway.v1.GatewayFrame` (gateway -> node: one `Restore` as the first
//! post-authentication message).

use prost::Message;
use rtdb_effects::Entropy;
use rtdb_pg_codec::PgType;
use rtdb_session::portable::{PortableBinding, Sealed, SessionImage, SessionStateKeyring};
use rtdb_value::error::{Anomaly, Code, ForbiddenKind, Kind, Result, RouteRefusal};
use rtdb_wire::gateway::v1::{GatewayFrame, NodeFrame, gateway_frame, node_frame};
use serde::{Deserialize, Serialize};

use crate::error::protocol;

/// Single reserved PostgreSQL framing tag used for `rtdb.gateway.v1` frames on gateway listeners.
pub const GATEWAY_SESSION_STATE_TAG: u8 = b'Y';

const PRINCIPAL_MISMATCH: Code = Code::new(
    "rtdb.pgwire/handoff-principal-mismatch",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);

/// One protocol-level prepared statement carried inside [`PgHandoff`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedPgStatement {
    pub name: String,
    pub text: String,
    pub declared_oids: Vec<i32>,
    pub result_types: Vec<PgType>,
}

/// Complete idle pgwire session handoff sealed under the pool-scoped `SessionStateKey`.
/// Never carries an open transaction, a retry key, or a permit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgHandoff {
    pub database_id: [u8; 16],
    pub principal: String,
    pub image: SessionImage,
    pub statements: Vec<PreparedPgStatement>,
}

fn handoff_binding() -> PortableBinding {
    PortableBinding::new("pg-handoff")
}

/// Seals a [`PgHandoff`] under the pool-scoped `SessionStateKeyring`.
pub fn seal_handoff(
    handoff: &PgHandoff,
    keyring: &SessionStateKeyring,
    entropy: Option<&dyn Entropy>,
) -> Result<Sealed<PgHandoff>> {
    Sealed::seal(handoff, keyring, &handoff_binding(), entropy)
}

/// Opens a sealed [`PgHandoff`] and verifies it belongs to `expected_database_id` and `expected_principal`.
/// A database mismatch is refused as `RouteRefusal::Gone`; a principal mismatch as `ForbiddenKind::PermissionDenied`.
pub fn open_handoff(
    sealed: &Sealed<PgHandoff>,
    keyring: &SessionStateKeyring,
    expected_database_id: [u8; 16],
    expected_principal: &str,
) -> Result<PgHandoff> {
    let handoff = sealed.open(keyring, &handoff_binding())?;
    if handoff.database_id != expected_database_id {
        return Err(Anomaly::route(
            RouteRefusal::Gone { rescope: Some("handoff-database-mismatch".into()) },
            "Gateway handoff belongs to a different database identity",
        ));
    }
    if handoff.principal != expected_principal {
        return Err(Anomaly::from_code(
            PRINCIPAL_MISMATCH,
            "Gateway handoff belongs to a different principal",
        ));
    }
    Ok(handoff)
}

/// Encodes a node -> gateway `State(Sealed<PgHandoff>)` protobuf frame.
pub fn encode_node_state(sealed: &Sealed<PgHandoff>) -> Vec<u8> {
    NodeFrame {
        frame: Some(node_frame::Frame::State(sealed.as_bytes().to_vec())),
    }
    .encode_to_vec()
}

/// Encodes a node -> gateway `AnswerDeadline(Timestamp)` protobuf frame from unix nanoseconds.
pub fn encode_answer_deadline(cutoff_nanos: i64) -> Vec<u8> {
    let seconds = cutoff_nanos.div_euclid(1_000_000_000);
    let nanos = cutoff_nanos.rem_euclid(1_000_000_000) as i32;
    NodeFrame {
        frame: Some(node_frame::Frame::AnswerDeadline(prost_types::Timestamp {
            seconds,
            nanos,
        })),
    }
    .encode_to_vec()
}

/// Decodes a node -> gateway `rtdb.gateway.v1.NodeFrame`.
pub fn decode_node_frame(bytes: &[u8]) -> Result<NodeFrame> {
    NodeFrame::decode(bytes).map_err(|_| protocol("Malformed rtdb.gateway.v1.NodeFrame"))
}

/// Encodes a gateway -> node `Restore` frame (`None` declares a fresh session).
pub fn encode_gateway_restore(sealed: Option<&Sealed<PgHandoff>>) -> Vec<u8> {
    let frame = sealed.map(|s| gateway_frame::Frame::Restore(s.as_bytes().to_vec()));
    GatewayFrame { frame }.encode_to_vec()
}

/// Decodes a gateway -> node `GatewayFrame` payload.
/// An absent `restore` payload declares a fresh session (`Ok(None)`).
pub fn decode_gateway_restore(bytes: &[u8]) -> Result<Option<Sealed<PgHandoff>>> {
    let decoded = GatewayFrame::decode(bytes)
        .map_err(|_| protocol("Malformed rtdb.gateway.v1.GatewayFrame"))?;
    match decoded.frame {
        None => Ok(None),
        Some(gateway_frame::Frame::Restore(payload)) if payload.is_empty() => Ok(None),
        Some(gateway_frame::Frame::Restore(payload)) => Ok(Some(Sealed::from_bytes(payload))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use rtdb_session::portable::{PortableSettings, ReadFloor, SessionStateKey};

    fn sample_handoff(db: [u8; 16], principal: &str) -> PgHandoff {
        PgHandoff {
            database_id: db,
            principal: principal.into(),
            image: SessionImage {
                settings: PortableSettings {
                    database: "app".into(),
                    timezone: "UTC".into(),
                    search_path: vec!["public".into()],
                    default_read_only: false,
                    statement_timeout_micros: None,
                    pinned_clock: None,
                    application_name: Some("psql".into()),
                    user_gucs: BTreeMap::new(),
                },
                read_floor: ReadFloor::default(),
                prepared: Vec::new(),
            },
            statements: vec![PreparedPgStatement {
                name: "s1".into(),
                text: "SELECT $1".into(),
                declared_oids: vec![23],
                result_types: vec![PgType::Int4],
            }],
        }
    }

    #[test]
    fn handoff_seals_rotates_and_rejects_database_or_principal_mismatch() {
        let db1 = [1u8; 16];
        let db2 = [2u8; 16];
        let k1 = SessionStateKey::new(1, [0x11; 32]);
        let k2 = SessionStateKey::new(2, [0x22; 32]);
        let old_ring = SessionStateKeyring::new(k1.clone());
        let rotated = SessionStateKeyring::new(k2).with_previous(k1);

        let handoff = sample_handoff(db1, "alice");
        let sealed = seal_handoff(&handoff, &old_ring, None).unwrap();

        let opened = open_handoff(&sealed, &rotated, db1, "alice").unwrap();
        assert_eq!(opened, handoff);

        let db_err = open_handoff(&sealed, &rotated, db2, "alice").unwrap_err();
        assert!(matches!(db_err.typed_kind(), Kind::Route(RouteRefusal::Gone { .. })));

        let principal_err = open_handoff(&sealed, &rotated, db1, "bob").unwrap_err();
        assert_eq!(principal_err.typed_kind(), &Kind::Forbidden(ForbiddenKind::PermissionDenied));
    }

    #[test]
    fn gateway_v1_frames_roundtrip_state_deadline_and_restore() {
        let ring = SessionStateKeyring::new(SessionStateKey::new(3, [0x33; 32]));
        let handoff = sample_handoff([5u8; 16], "alice");
        let sealed = seal_handoff(&handoff, &ring, None).unwrap();

        let state_bytes = encode_node_state(&sealed);
        let decoded_state = decode_node_frame(&state_bytes).unwrap();
        assert_eq!(decoded_state.frame, Some(node_frame::Frame::State(sealed.as_bytes().to_vec())));

        let deadline_bytes = encode_answer_deadline(1_700_000_000_123_456_789);
        let decoded_deadline = decode_node_frame(&deadline_bytes).unwrap();
        assert_eq!(
            decoded_deadline.frame,
            Some(node_frame::Frame::AnswerDeadline(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 123_456_789,
            }))
        );

        let restore_bytes = encode_gateway_restore(Some(&sealed));
        assert_eq!(decode_gateway_restore(&restore_bytes).unwrap(), Some(sealed));

        let fresh_bytes = encode_gateway_restore(None);
        assert_eq!(decode_gateway_restore(&fresh_bytes).unwrap(), None);
    }
}
