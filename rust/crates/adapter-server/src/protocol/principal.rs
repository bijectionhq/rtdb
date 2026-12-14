use rtdb_auth::Principal;
use rtdb_history::history_pin::feed_pin_name;

pub fn submit_principal(principal: &Principal) -> [u8; 32] {
    match principal.user_id() {
        Some(user) => rtdb_typed::submit::principal_digest(user),
        None => principal.receipt_namespace().into_bytes(),
    }
}

pub fn principal_pin_name(principal: &Principal, pin_id: u64) -> String {
    match principal.user_id() {
        Some(user) => feed_pin_name(user.as_bytes(), pin_id),
        None => feed_pin_name(principal.receipt_namespace().as_bytes(), pin_id),
    }
}
