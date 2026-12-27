use rtdb_auth::Principal;
use rtdb_history::history_pin::feed_pin_name;

/// The owner of a Data submission's receipts, change interests and read marks: the principal's receipt namespace, the
/// same stable-actor identity Native and SQL writes are decided under. An account's subject alone is not an owner:
/// the same subject at another OIDC issuer or as a local account is another actor.
pub fn submit_principal(principal: &Principal) -> [u8; 32] {
    principal.receipt_namespace().into_bytes()
}

pub fn principal_pin_name(principal: &Principal, pin_id: u64) -> String {
    feed_pin_name(principal.receipt_namespace().as_bytes(), pin_id)
}
