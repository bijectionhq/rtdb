//! Original-birth selection for name-only keyed requests, shared by Native Transact/TxStatus and SQL commit.
//!
//! Both protocols name a database by name only, so a name rebound to another birth would otherwise let a lost-reply
//! retry admit fresh work under the same key at the new birth. The key's scope is bound to the exact database birth at
//! its first admission by the owner of the principal's key namespace (Control's principal-scoped register), and every
//! keyed path resolves that binding before it constructs a receipt identity. Native and SQL decide in one ledger slot
//! shape, `(key, the actor's receipt namespace, anchor)`, so the slot a binding names is the slot the original write
//! decided in, whichever protocol sent it.

use rtdb_auth::Principal;
use rtdb_database::transaction::OrderedReceipt;
use rtdb_tx::transaction_api::request::Anchor;
use rtdb_value::{coord::DatabaseId as Db, error::ConflictKind};
use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, timestamp::Timestamp};

/// Where a key's original birth lies relative to the database a request names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyOrigin {
    /// The key is bound to the named database's birth: the receipt lookup there settles it.
    Current,
    /// The key has no binding: its first use, which a TxStatus answers as an ordinary miss at the named database.
    Unbound,
    /// The key is bound to another birth: the name was rebound since its first admission.
    Rebound { original: Db },
}

/// The cell's principal-scoped `(actor, key) -> birth` bindings, which a node consults on behalf of its authenticated
/// principal; a node outside any cell supplies none.
#[async_trait::async_trait]
pub trait KeyBirths: Send + Sync {
    /// Binds `key` in `principal`'s namespace to the current birth of `database` on its first use, before admission
    /// (bind-then-admit), and answers where the key's original birth lies.
    async fn bind(&self, principal: &Principal, key: &[u8], database: [u8; 16], not_after: Option<Timestamp>, anchor: Option<&Anchor>) -> Result<KeyOrigin>;

    /// Where the key's original birth lies, without binding it.
    async fn resolve(&self, principal: &Principal, key: &[u8], database: [u8; 16]) -> Result<KeyOrigin>;

    /// A complete lookup of the bound slot. A failure supplies no evidence of absence.
    async fn original_receipt(&self, principal: &Principal, key: &[u8], original: Db) -> Result<OriginalReceipt>;
}

pub enum OriginalReceipt {
    Recorded(OrderedReceipt),
    Absent,
}

/// The answer a keyed request whose key lies at `origin` takes before admission: the original birth's receipt for a
/// rebound key, or `None` to decide at the named birth.
pub async fn settle_origin(
    origin: KeyOrigin, births: &dyn KeyBirths, principal: &Principal, key: &[u8],
) -> Result<Option<OrderedReceipt>> {
    match origin {
        KeyOrigin::Current | KeyOrigin::Unbound => Ok(None),
        KeyOrigin::Rebound { original } => settle(births.original_receipt(principal, key, original).await).map(Some),
    }
}

/// Only a complete lookup that found no receipt releases the key; any failure leaves its prior use unknown.
fn settle(read: Result<OriginalReceipt>) -> Result<OrderedReceipt> {
    match read {
        Ok(OriginalReceipt::Recorded(receipt)) => Ok(receipt),
        Ok(OriginalReceipt::Absent) => Err(Anomaly::from_code(
            Kind::Conflict(ConflictKind::RetryBirthRebound).code(),
            "The original database has no receipt for this key and the name has been rebound",
        )),
        Err(_) => Err(Anomaly::from_code(
            Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The original transaction outcome cannot be established",
        ).with_prior_use_unknown()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_proved_rebound_miss_releases_the_key() {
        let absent = settle(Ok(OriginalReceipt::Absent)).err().unwrap();
        assert_eq!(absent.kind, Kind::Conflict(ConflictKind::RetryBirthRebound));
        assert!(!absent.prior_use_unknown());
        let unreadable = settle(Err(Anomaly::gone("Original dropped"))).err().unwrap();
        assert_eq!(unreadable.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert!(unreadable.prior_use_unknown());
    }
}
