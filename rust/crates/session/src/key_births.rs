//! Original-birth selection for name-only keyed requests, shared by Native Transact/TxStatus and SQL commit.
//!
//! Both protocols name a database by name only, so a name rebound to another birth would otherwise let a lost-reply
//! retry admit fresh work under the same key at the new birth. The key's scope is bound to the exact database birth at
//! its first admission by the owner of the principal's key namespace (Control's principal-scoped register), and every
//! keyed path resolves that binding before it constructs a receipt identity. Native and SQL decide in one ledger slot
//! shape, `(key, the actor's receipt namespace, anchor)`, so the slot a binding names is the slot the original write
//! decided in, whichever protocol sent it.

use rtdb_value::error::public;
use std::future::Future;

use rtdb_trust::principal::Principal;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_tx_contract::transaction_api::request::Anchor;
use {rtdb_storage_encoding::coord::DatabaseId as Db, rtdb_value::error::{Anomaly, ConflictKind, Kind, NotFoundKind, Result, UnavailableKind, WriteEnd}, rtdb_domain::retry_identity::RetryIdentity};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settle_step;
pub use settle_step::{History, Original, history_read};
use settle_step::Key;

/// Where a key's original birth lies relative to the database a request names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyOrigin {
    /// The key is bound to the named database's birth: the receipt lookup there settles it.
    Current,
    /// The key has no binding: its first use, which a TxStatus answers as an ordinary miss at the named database.
    Unbound,
    /// The key is bound to another birth: the name was rebound since its first admission.
    Rebound { original: Db },
    /// Control did not answer. A key is bound before it is written, so a receipt of it in the named database's own log is its
    /// one outcome. A log without one proves nothing, because the key can be bound elsewhere.
    Unanswered,
}

/// The cell's principal-scoped `(actor, key) -> birth` bindings, which a node consults on behalf of its authenticated
/// principal; a node outside any cell supplies none.
#[async_trait::async_trait]
pub trait KeyBirths: Send + Sync {
    /// Binds `key` in `principal`'s namespace to the current birth of `database` on its first use, before admission
    /// (bind-then-admit), and answers where the key's original birth lies.
    async fn bind(&self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>) -> Result<KeyOrigin>;

    /// Where the key's original birth lies, without binding it. A key bound at `database` under another anchor is refused
    /// ([`another_place`]): a lookup at `anchor` would miss its receipt and read as a key never used.
    async fn resolve(
        &self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>,
    ) -> Result<KeyOrigin>;

    /// A complete lookup of the bound slot. A failure supplies no evidence of absence.
    async fn original_receipt(&self, principal: &Principal, key: &RetryIdentity, original: Db) -> Result<OriginalReceipt>;
}

/// The refusal of a request that names another anchor than its key's. The key's slot is its anchor's, so nothing read or
/// decided at the named anchor settles the key.
pub fn another_place() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::RetryAnotherPlace).code(),
        "The key's receipt is kept at another anchor than the request names",
    ).with_prior_use_unknown()
}

/// The anchor rule of a node without [`KeyBirths`]. It cannot tell which anchor a key was first used with, so it keeps
/// every receipt at Home, and a request that names an anchor asks at another place.
pub fn require_home(anchor: Option<&Anchor>) -> Result<()> {
    if settle_step::at_home(anchor) { Ok(()) } else { Err(another_place()) }
}

pub enum OriginalReceipt {
    Recorded(Receipt),
    /// The history that was read holds no receipt for the key.
    Missed(History),
}

/// The answer a keyed request whose key lies at `origin` takes before admission: the original birth's receipt for a
/// rebound key, the receipt that the named database `recorded` while Control does not answer, or `None` to decide at the
/// named birth.
pub async fn settle_origin(
    origin: KeyOrigin, births: &dyn KeyBirths, principal: &Principal, key: &RetryIdentity,
    recorded: impl Future<Output = Result<Receipt>>,
) -> std::result::Result<Option<Receipt>, WriteEnd> {
    match origin {
        KeyOrigin::Current | KeyOrigin::Unbound => Ok(None),
        KeyOrigin::Rebound { original } =>
            settle(births.original_receipt(principal, key, original).await).map(Some).map_err(WriteEnd::answered),
        KeyOrigin::Unanswered => recorded.await.map(Some).map_err(|error| WriteEnd::behind(unanswered(&error))),
    }
}

/// The refusal while Control does not answer and the named database has no receipt to give, for whatever reason.
/// Its caller leaves the key open.
fn unanswered(error: &Anomaly) -> Anomaly {
    tracing::debug!(code = %error.code.name, "The named database gives no receipt for a key while Control does not answer");
    Anomaly::from_code(
        Kind::Unavailable(UnavailableKind::Unavailable).code(),
        "Control does not answer, and the named database has no receipt for this request; ask again with the same key",
    )
}

/// `receipt` if `database` decided it. One that it inherited is of a key of its ancestor, which only Control may point to.
pub(crate) fn own_receipt(receipt: Receipt, database: [u8; 16]) -> Result<Receipt> {
    settle_step::local_receipt(receipt.basis.database_id(), database, receipt).ok_or_else(||
        Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The receipt is of an ancestor of the named database"))
}

/// The answer of a rebound key: its receipt, or the refusal that says whether the key is free ([`settle_step::settled`]). An expired key
/// keeps its own refusal: no later lookup can settle it.
fn settle(read: Result<OriginalReceipt>) -> Result<Receipt> {
    let lookup = match read {
        Ok(OriginalReceipt::Recorded(receipt)) => return Ok(receipt),
        Ok(OriginalReceipt::Missed(history)) => Ok(history),
        Err(error) => Err((matches!(error.kind, Kind::NotFound(NotFoundKind::KeyExpired)), error)),
    };
    let key = settle_step::without_receipt(lookup).map_err(Anomaly::with_prior_use_unknown)?;
    Err(refusal(key))
}

fn refusal(key: Key) -> Anomaly {
    match key {
        Key::Released => Anomaly::from_code(
            public::RETRY_BIRTH_REBOUND.code(),
            "The name has been rebound, and the original database has ended without a receipt for this key; nothing was applied under it",
        ),
        Key::Open => Anomaly::from_code(
            public::RETRY_BIRTH_REBOUND.code(),
            "The name has been rebound, and the original database has no receipt for this key yet; this does not show the write did not apply. Ask again with the same key, and do not write under a new one",
        ).with_prior_use_unknown(),
        Key::HistoryLost => Anomaly::from_code(
            Kind::Conflict(ConflictKind::RetryHistoryLost).code(),
            "The original database was lost and the history that survived has no receipt for this key",
        ).with_prior_use_unknown(),
        Key::Unknown => Anomaly::from_code(
            Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The original transaction outcome cannot be established",
        ).with_prior_use_unknown(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_without_bindings_keeps_every_receipt_at_home() {
        let anchor = Anchor { group: String::new(), locality: rtdb_storage_encoding::id::EntityId::Integer(1) };
        assert!(require_home(None).is_ok());
        let refused = require_home(Some(&anchor)).unwrap_err();
        assert_eq!(refused.kind, Kind::Conflict(ConflictKind::RetryAnotherPlace));
        assert!(refused.prior_use_unknown());
    }

    #[test]
    fn only_a_miss_at_an_ended_original_releases_the_key() {
        let absent = settle(Ok(OriginalReceipt::Missed(History::Whole))).err().unwrap();
        assert_eq!(absent.code.detail, Some(public::RETRY_BIRTH_REBOUND));
        assert!(!absent.prior_use_unknown());
        let open = settle(Ok(OriginalReceipt::Missed(History::SoFar))).err().unwrap();
        assert_eq!(open.code.detail, Some(public::RETRY_BIRTH_REBOUND));
        assert!(open.prior_use_unknown());
        let lost = settle(Ok(OriginalReceipt::Missed(History::Survived))).err().unwrap();
        assert_eq!(lost.kind, Kind::Conflict(ConflictKind::RetryHistoryLost));
        assert!(lost.prior_use_unknown());
        let unreadable = settle(Err(Anomaly::gone("Original dropped"))).err().unwrap();
        assert_eq!(unreadable.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert!(unreadable.prior_use_unknown());
        let expired = settle(Err(rtdb_domain::retry_key::expired_key(rtdb_value::timestamp::Timestamp(9)))).err().unwrap();
        assert_eq!(expired.kind, Kind::NotFound(NotFoundKind::KeyExpired));
        assert!(expired.prior_use_unknown());
    }
}
