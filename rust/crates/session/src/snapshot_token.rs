//! Stateless, sealed, per-database SQL snapshot tokens (Pass J §3.2).
//!
//! - [`SnapshotToken`] encodes `(database_id, cut_position, cap)` sealed to principal and history via
//!   [`SessionStateKeyring`], with no server state, no clock, no time zone, and no temporal selectors.
//! - [`issue`] takes `&CommittedCapture`, so issuing a token over an overlaid capture is unrepresentable.
//! - [`SnapshotToken::to_selector`] yields `ReadSelector { floor: session_floor, point: ReadPoint::Exact(cut), cap }`
//!   for normal cell admission, recomputing shard placement at that cut.
//!
//! SQL has no offset page continuation. A continuation that resumes a read must seal the family mask it captured or
//! re-admit the mask at redemption; an offset over `(cut, offset)` alone would resume under a mask the first page
//! never saw.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named;

use base64::Engine as _;
use bijection_effects::Entropy;
use rtdb_history::attachment::read_selector::{ReadPoint, ReadSelector};
use rtdb_query::CommittedCapture;
use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_value::{error::{Anomaly, Code, IncorrectKind, Kind, Result}, timestamp::Timestamp};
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

    /// Whether an admitted read, by its cut and the history that holds it, is the one this token names. A capture that
    /// is no committed read has neither, and no token names it.
    pub(crate) fn names(&self, admitted: Option<(Basis, [u8; 32])>) -> bool {
        named::is_named(admitted, self.cut(), self.history)
    }

    /// Redeems this token as a [`ReadSelector`] under the redeeming session's `floor` (Pass J §3.2 M10) and the
    /// statement's own cap. The tighter cap holds, so a redemption never sees more than the token's issuer did.
    pub fn to_selector(&self, session_floor: Option<Basis>, statement_cap: Option<Timestamp>) -> ReadSelector {
        ReadSelector {
            floor: session_floor,
            point: ReadPoint::Exact(self.cut()),
            cap: rtdb_storage_encoding::tighter_limit::tighter_limit(self.cap, statement_cap),
        }
    }
}

/// Issues a stateless, sealed SQL snapshot token for `database` from a [`CommittedCapture`].
///
/// Accepting only a `&CommittedCapture` makes issuing a token for an overlaid read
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
    if !named::same_database(payload.database_id, expected_database_id) {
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
    use rtdb_adapter_feeds::read_capture::CapturedHead;
    use rtdb_query::MemoryDatabase;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_storage_encoding::{coord::TimedCut, position::{TransactionKey, TxId}};
    use {rtdb_storage_encoding::{id::TableRef, ordered::StructFields, value::Value}, rtdb_value::time::Interval};
    use std::sync::Arc;

    fn keyring() -> SessionStateKeyring {
        SessionStateKeyring::new(SessionStateKey::new(1, [0x42; 32]))
    }

    #[test]
    fn matching_position_requires_the_same_database_and_the_same_history() {
        let token = SnapshotToken { database_id: [0; 16], cut_position: u64::MAX, cap: None, history: [0; 32] };
        let mut other_db = token.database_id;
        other_db[15] = 1;
        let mut other_history = token.history;
        other_history[31] = 1;
        assert!(named::same_database(token.database_id, token.database_id));
        assert!(!named::same_database(token.database_id, other_db));
        assert!(token.names(Some((token.cut(), token.history))));
        assert!(!token.names(Some((Basis::new(other_db, token.cut_position), token.history))));
        assert!(!token.names(Some((token.cut(), other_history))));
        assert!(!token.names(None));
    }

    #[tokio::test]
    async fn snapshot_token_round_trips_with_its_history_and_enforces_principal_and_database() {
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
        let opened = authenticated_snapshot(&token, db_id, "alice", &ring).unwrap();
        assert_eq!(opened.history, history, "the attachment compares the history of the cut it admits");
        let redeemed = |cap| ReadSelector { floor, point: ReadPoint::Exact(basis), cap };
        assert_eq!(opened.to_selector(floor, None), redeemed(cap));
        assert_eq!(opened.to_selector(floor, Some(Timestamp(400))), redeemed(Some(Timestamp(400))));
        assert_eq!(opened.to_selector(floor, Some(Timestamp(600))), redeemed(cap), "a statement never widens the cap");
        assert!(opened.names(Some((basis, history))));
        for other in [None, Some((basis, [0xAB; 32])), Some((Basis::new(db_id, 2), history))] {
            assert!(!opened.names(other));
        }

        assert_eq!(
            authenticated_snapshot(&token, db_id, "bob", &ring).unwrap_err().code.name,
            "rtdb.session/invalid-snapshot-token"
        );
        assert_eq!(
            authenticated_snapshot(&token, [1u8; 16], "alice", &ring).unwrap_err().code.name,
            "rtdb.session/invalid-snapshot-token"
        );
    }
}
