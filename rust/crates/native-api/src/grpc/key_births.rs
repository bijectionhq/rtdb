//! Original-birth selection for name-only keyed requests (authz NOTE, coordinator resolution of Confirm 3).
//!
//! A Native Transact or TxStatus names its database by name only, so a name rebound to another birth would otherwise
//! let a lost-reply retry admit fresh work under the same key at the new birth. The key's scope is bound to the exact
//! database birth at its first admission by the owner of the principal's key namespace (Control's principal-scoped
//! register), and every keyed path resolves that binding before it constructs a receipt identity.

use rtdb_auth::Principal;
use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, timestamp::Timestamp};

/// Where a key's original birth lies relative to the database a request names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyOrigin {
    /// The key is bound to the named database's birth: the receipt lookup there settles it.
    Current,
    /// The key has no binding: its first use, which a TxStatus answers as an ordinary miss at the named database.
    Unbound,
    /// The key is bound to another birth: the name was rebound since its first admission.
    Rebound,
}

/// The cell's principal-scoped `(actor, key) -> birth` bindings, which a node consults on behalf of its authenticated
/// principal; a node outside any cell supplies none.
#[async_trait::async_trait]
pub trait KeyBirths: Send + Sync {
    /// Binds `key` in `principal`'s namespace to the current birth of `database` on its first use, before admission
    /// (bind-then-admit), and answers where the key's original birth lies.
    async fn bind(&self, principal: &Principal, key: &[u8], database: [u8; 16], not_after: Option<Timestamp>) -> Result<KeyOrigin>;

    /// Where the key's original birth lies, without binding it.
    async fn resolve(&self, principal: &Principal, key: &[u8], database: [u8; 16]) -> Result<KeyOrigin>;
}

/// Admission of a keyed request at `origin`: never fresh work and never a fresh miss at a rebound name. The original
/// birth's receipt is not readable from this attachment, so the answer is indeterminate and the key stays bound.
pub(crate) fn admit_origin(origin: KeyOrigin) -> Result<()> {
    match origin {
        KeyOrigin::Current | KeyOrigin::Unbound => Ok(()),
        KeyOrigin::Rebound => Err(Anomaly::from_code(
            Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The key was first admitted at an earlier birth of this name; its outcome is not readable here",
        ).with_prior_use_unknown()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rebound_key_is_never_admitted_as_fresh_work_and_its_outcome_stays_indeterminate() {
        assert!(admit_origin(KeyOrigin::Current).is_ok());
        assert!(admit_origin(KeyOrigin::Unbound).is_ok());
        let rebound = admit_origin(KeyOrigin::Rebound).unwrap_err();
        assert_eq!(rebound.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert!(rebound.prior_use_unknown());
    }
}
