//! Translate ledger refusals and return the checked identity to the caller.

use super::ledger::{self, RetryIdentity};
use rtdb_storage_encoding::hash::Digest;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const INVALID_RETRY_IDENTITY: Code = Code {
    name: "rtdb/invalid-retry-identity",
    kind: Kind::Incorrect(IncorrectKind::Invalid),
    detail: None,
};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(INVALID_RETRY_IDENTITY), out.message is Some,
))]
pub(super) fn invalid(error: ledger::Invalid) -> Anomaly { Anomaly::from_code(INVALID_RETRY_IDENTITY, error.said()) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> result is Ok,
    result matches Ok(key) ==> out == Ok(key),
    out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some,
))]
pub(super) fn identity_result(result: std::result::Result<RetryIdentity, ledger::Invalid>) -> Result<RetryIdentity> {
    result.map_err(invalid)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RetryIdentity {
    /// The reply_inputs area checks the concrete derivation against the receipt layout.
    /// For any such derivation, pass it the original inputs and translate only its refusals.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|scope: &[u8], owner: &Digest| #[trigger] call_requires(derive, (self, scope, owner)),
        ensures
            out matches Ok(key) ==> call_ensures(derive, (self, domain, principal), Ok(key)),
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some
                && (exists|reason: ledger::Invalid| #[trigger] call_ensures(derive, (self, domain, principal), Err(reason))),
    ))]
    pub(super) fn receipt_with<F>(&self, domain: &[u8], principal: &Digest, derive: F) -> Result<Self>
    where
        F: FnOnce(&Self, &[u8], &Digest) -> std::result::Result<Self, ledger::Invalid>,
    {
        let result = derive(self, domain, principal);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Err(reason) = result {
                assert(call_ensures(derive, (self, domain, principal), Err(reason)));
            }
        }
        identity_result(result)
    }
}
