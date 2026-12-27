use rtdb_auth::Principal;

/// The owner of a Data submission's receipts, change interests and read marks: the principal's receipt namespace, the
/// same stable-actor identity Native and SQL writes are decided under. An account's subject alone is not an owner:
/// the same subject at another OIDC issuer or as a local account is another actor.
pub fn submit_principal(principal: &Principal) -> [u8; 32] {
    principal.receipt_namespace().into_bytes()
}
