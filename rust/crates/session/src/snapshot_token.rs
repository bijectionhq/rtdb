//! Stateless, sealed, per-database SQL snapshot tokens (Pass J §3.2).
//!
//! - [`SnapshotToken`] encodes `(database_id, cut_position, cap)` sealed to principal and history via
//!   [`SessionStateKeyring`], with no server state, no clock, no time zone, and no temporal selectors.
//! - [`issue`] takes `&CommittedCapture`, so issuing a token over an overlaid capture is unrepresentable.
//! - [`redeem`] yields `ReadSelector { floor: session_floor, point: ReadPoint::Exact(cut), cap }` for normal
//!   cell admission, recomputing shard placement at that cut.
//!
//! SQL has no offset page continuation. A continuation that resumes a read must seal the family mask it captured or
//! re-admit the mask at redemption; an offset over `(cut, offset)` alone would resume under a mask the first page
//! never saw.

use base64::Engine as _;
use logkeeper_contract::effects::Entropy;
use rtdb_database::read_selector::{ReadPoint, ReadSelector};
use rtdb_query::CommittedCapture;
use rtdb_value::{
    coord::Cut as Basis,
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::portable::{PortableBinding, Sealed, SessionStateKeyring};

const SNAPSHOT_TOKEN_PREFIX: &str = "rtdb-snap-v1:";

const INVALID_SNAPSHOT_TOKEN: Code = Code::new(
    "rtdb.session/invalid-snapshot-token",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// Per-database SQL snapshot cut encoded inside a sealed token: no clock, time zone, or temporal selectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotToken {
    pub database_id: [u8; 16],
    pub cut_position: u64,
    pub cap: Option<Timestamp>,
    pub history: [u8; 32],
}

impl SnapshotToken {
    pub fn cut(&self) -> Basis {
        Basis::new(self.database_id, self.cut_position)
    }

    /// Redeems this token as a [`ReadSelector`] under the redeeming session's `floor` (Pass J §3.2 M10).
    pub fn to_selector(&self, session_floor: Option<Basis>) -> ReadSelector {
        ReadSelector {
            floor: session_floor,
            point: ReadPoint::Exact(self.cut()),
            cap: self.cap,
        }
    }
}

/// Issues a stateless, sealed SQL snapshot token for `database` from a [`CommittedCapture`].
///
/// Accepting `&CommittedCapture` (rather than `&ReadCapture`) makes issuing a token for an overlaid read
/// unrepresentable by construction (Pass J §3.2 D14).
pub fn issue(
    capture: &CommittedCapture,
    database: &str,
    principal: &str,
    history: [u8; 32],
    keyring: &SessionStateKeyring,
    entropy: Option<&dyn Entropy>,
) -> Result<String> {
    let db = capture.database(database)?;
    let cut = db.cut();
    let payload = SnapshotToken {
        database_id: cut.basis.database_id(),
        cut_position: cut.basis.position(),
        cap: db.cap(),
        history,
    };
    let binding = snapshot_binding(payload.database_id, principal);
    let sealed = Sealed::seal(&payload, keyring, &binding, entropy)?;
    Ok(format!(
        "{SNAPSHOT_TOKEN_PREFIX}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sealed.as_bytes())
    ))
}

/// Opens a sealed SQL snapshot token and converts it to a [`ReadSelector`] for cell admission.
pub fn redeem(
    token: &str,
    expected_database_id: [u8; 16],
    principal: &str,
    expected_history: [u8; 32],
    session_floor: Option<Basis>,
    keyring: &SessionStateKeyring,
) -> Result<ReadSelector> {
    let payload = open_snapshot_token(token, expected_database_id, principal, expected_history, keyring)?;
    Ok(payload.to_selector(session_floor))
}

/// Opens and verifies a sealed SQL snapshot token without server state.
pub fn open_snapshot_token(
    token: &str,
    expected_database_id: [u8; 16],
    principal: &str,
    expected_history: [u8; 32],
    keyring: &SessionStateKeyring,
) -> Result<SnapshotToken> {
    let payload = authenticated_snapshot(token, expected_database_id, principal, keyring)?;
    if payload.history != expected_history {
        return Err(invalid_token("SQL snapshot token does not match database history"));
    }
    Ok(payload)
}

/// Authenticates the token's database and principal before exact-cut admission.
/// The serving attachment checks the history of the admitted cut before use.
pub(crate) fn authenticated_snapshot(
    token: &str,
    expected_database_id: [u8; 16],
    principal: &str,
    keyring: &SessionStateKeyring,
) -> Result<SnapshotToken> {
    let encoded = token
        .strip_prefix(SNAPSHOT_TOKEN_PREFIX)
        .ok_or_else(|| invalid_token("Unrecognized SQL snapshot token format"))?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| invalid_token("Malformed SQL snapshot token encoding"))?;
    let binding = snapshot_binding(expected_database_id, principal);
    let payload: SnapshotToken = Sealed::from_bytes(bytes)
        .open(keyring, &binding)
        .map_err(|_| invalid_token("SQL snapshot token failed authentication"))?;
    if payload.database_id != expected_database_id {
        return Err(invalid_token("SQL snapshot token belongs to another database"));
    }
    Ok(payload)
}

pub(crate) fn history_identity(read: &rtdb_database::held_read::HeldRead) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb/snapshot-history/v1\0")
        .chain_update(read.cut().basis.database_id())
        .chain_update(read.history_incarnation().to_be_bytes())
        .finalize().into()
}

fn snapshot_binding(database_id: [u8; 16], principal: &str) -> PortableBinding {
    PortableBinding::new("snapshot-token")
        .for_database(database_id)
        .for_principal(principal)
}

fn invalid_token(message: &str) -> Anomaly {
    Anomaly::from_code(INVALID_SNAPSHOT_TOKEN, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::portable::SessionStateKey;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_database::read_capture::CapturedHead;
    use rtdb_query::MemoryDatabase;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{
        coord::TimedCut,
        id::TableRef,
        ordered::StructFields,
        position::{TransactionKey, TxId},
        time::Interval,
        value::Value,
    };
    use std::sync::Arc;

    fn keyring() -> SessionStateKeyring {
        SessionStateKeyring::new(SessionStateKey::new(1, [0x42; 32]))
    }

    #[tokio::test]
    async fn snapshot_token_round_trips_and_enforces_principal_database_and_history() {
        let db_id = [9u8; 16];
        let history = [0xAA; 32];
        let basis = Basis::new(db_id, 1);
        let cut = TimedCut { basis, system_time: Timestamp(600) };
        let state = MemoryDatabase::default();
        state.put(
            TransactionKey { tx_id: TxId(1), system_time: cut.system_time }, TableRef::new("public", "docs"),
            StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL, &MemoryBudget::new(1 << 20),
        );
        let monotonic = rtdb_effects::system::monotonic();
        let snapshot = state.snapshot(Arc::clone(&monotonic));
        let empty = CapturedHead::empty_in_memory(db_id);
        let head = empty.state().clone().with_snapshot(snapshot.partitions()[0].snapshot().clone())
            .with_meta(Arc::new(empty.state().meta.advance(cut).unwrap()));
        let read = CapturedHead::from(head).read(cut, &[]).await.unwrap();
        let files = Arc::new(BufferPool::in_memory(1 << 20, monotonic)).into();
        let cap = Some(Timestamp(500));
        let database = read.into_capture(&files).unwrap().with_system_time_cap(cap).unwrap();
        let capture = CommittedCapture::single("xtdb", database);
        let ring = keyring();
        let token = issue(&capture, "xtdb", "alice", history, &ring, None).unwrap();

        let floor = Some(basis);
        let selector = redeem(&token, db_id, "alice", history, floor, &ring).unwrap();
        assert_eq!(selector, ReadSelector {
            floor,
            point: ReadPoint::Exact(basis),
            cap,
        });

        assert_eq!(
            redeem(&token, db_id, "bob", history, None, &ring).unwrap_err().code.name,
            "rtdb.session/invalid-snapshot-token"
        );
        assert_eq!(
            redeem(&token, [1u8; 16], "alice", history, None, &ring).unwrap_err().code.name,
            "rtdb.session/invalid-snapshot-token"
        );
        assert_eq!(
            redeem(&token, db_id, "alice", [0xBB; 32], None, &ring).unwrap_err().code.name,
            "rtdb.session/invalid-snapshot-token"
        );
    }
}
