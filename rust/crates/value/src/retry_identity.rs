//! Retry identity: the one place a key's horizon is written into, and read out of, its bytes.
//!
//! Every retry key belongs to exactly one class, and its first bit names it. A bounded key starts with that bit set over
//! its horizon, a nonnegative count of microseconds since the Unix epoch in big-endian order, so no caller can present the
//! identity with another horizon: other bytes are another key. A perpetual key has the bit clear and never expires.
//!
//! A key without its horizon could only be refused by finding the row it left, so that row could never be dropped. A
//! bounded key is refused from its own bytes once the keeper-witnessed lower bound on now reaches its horizon, before any
//! row is read, so the row answers nothing from then on and compaction may drop it.

use crate::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

pub const INVALID_RETRY_IDENTITY: Code = Code::new("rtdb/invalid-retry-identity", Kind::Incorrect(IncorrectKind::Invalid));

/// The bytes of a bounded key that hold its class and its horizon.
pub const HORIZON_BYTES: usize = 8;
/// The shortest and the longest nonce [`bounded`] accepts, which keep the key within the 16 to 64 bytes every ledger admits.
pub const MIN_NONCE_BYTES: usize = 16;
pub const MAX_NONCE_BYTES: usize = 56;

const BOUNDED: u8 = 0x80;

/// The horizon of `key`, or `None` for a perpetual key.
pub fn horizon(key: &[u8]) -> Option<Timestamp> {
    let mut head = *key.first_chunk::<HORIZON_BYTES>()?;
    if head[0] & BOUNDED == 0 { return None; }
    head[0] &= !BOUNDED;
    Some(Timestamp(i64::from_be_bytes(head)))
}

/// Whether `key` has reached its horizon at the keeper-witnessed lower bound `witnessed`. A perpetual key never does, and
/// nothing expires while no bound is witnessed. Admission, replay and reclamation all ask this one question.
pub fn expired(key: &[u8], witnessed: Option<Timestamp>) -> bool {
    horizon(key).zip(witnessed).is_some_and(|(horizon, witnessed)| witnessed >= horizon)
}

/// The key that names one logical operation until `horizon`. The caller keeps these bytes for every retry of it, and never
/// mints another key for an operation whose outcome is unknown.
pub fn bounded(horizon: Timestamp, nonce: &[u8]) -> Result<Vec<u8>> {
    if horizon.0 < 0 || !(MIN_NONCE_BYTES..=MAX_NONCE_BYTES).contains(&nonce.len()) {
        return Err(Anomaly::from_code(
            INVALID_RETRY_IDENTITY,
            "A bounded retry key needs a horizon at or after the Unix epoch and a nonce of 16 to 56 bytes",
        ));
    }
    Ok(encode(horizon, nonce))
}

/// A bounded key this process mints for one call, under a fresh random `nonce`. A horizon before the epoch is the epoch,
/// which every admission refuses as expired.
pub fn minted(horizon: Timestamp, nonce: [u8; 16]) -> Vec<u8> {
    encode(Timestamp(horizon.0.max(0)), &nonce)
}

fn encode(horizon: Timestamp, nonce: &[u8]) -> Vec<u8> {
    let mut head = horizon.0.to_be_bytes();
    head[0] |= BOUNDED;
    [head.as_slice(), nonce].concat()
}

/// `bytes` as a perpetual key: a digest has an arbitrary first bit, which would otherwise read as a horizon.
pub fn perpetual<B: AsMut<[u8]>>(mut bytes: B) -> B {
    if let Some(first) = bytes.as_mut().first_mut() { *first &= !BOUNDED; }
    bytes
}

/// The ledger key derived from `key` by `digest`, in the class and under the horizon of `key`, so the stored row alone
/// shows when it may be dropped.
pub fn derived(key: &[u8], digest: [u8; 32]) -> Vec<u8> {
    match horizon(key) {
        Some(_) => [&key[..HORIZON_BYTES], digest.as_slice()].concat(),
        None => perpetual(digest).to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_key_carries_its_horizon_and_expires_exactly_there() {
        for at in [0, 1, 1_800_000_000_000_000, i64::MAX] {
            let key = bounded(Timestamp(at), &[7; 24]).unwrap();
            assert_eq!((key.len(), horizon(&key)), (32, Some(Timestamp(at))));
            assert!(expired(&key, Some(Timestamp(at))));
            assert!(!expired(&key, None));
            if at > 0 { assert!(!expired(&key, Some(Timestamp(at - 1)))); }
        }
    }

    #[test]
    fn a_perpetual_key_never_expires_and_a_digest_is_made_perpetual() {
        assert!(!expired(&[7; 16], Some(Timestamp::MAX)));
        let digest = [0xff; 32];
        assert!(horizon(&digest).is_some(), "an unmarked digest reads as a horizon");
        let key = perpetual(digest);
        assert_eq!((horizon(&key), &key[1..]), (None, &digest[1..]));
    }

    #[test]
    fn a_derived_key_keeps_its_class_and_horizon() {
        let key = bounded(Timestamp(42), &[7; 16]).unwrap();
        let derived_key = derived(&key, [0x11; 32]);
        assert_eq!((horizon(&derived_key), &derived_key[HORIZON_BYTES..]), (Some(Timestamp(42)), [0x11; 32].as_slice()));
        assert_eq!(horizon(&derived(&[7; 16], [0xff; 32])), None);
    }

    #[test]
    fn another_horizon_is_another_key() {
        let nonce = [7; 24];
        assert_ne!(bounded(Timestamp(1), &nonce).unwrap(), bounded(Timestamp(2), &nonce).unwrap());
    }

    #[test]
    fn a_negative_horizon_or_a_nonce_out_of_bounds_is_refused() {
        assert!(bounded(Timestamp(-1), &[0; 16]).is_err());
        assert!(bounded(Timestamp(1), &[0; 15]).is_err());
        assert!(bounded(Timestamp(1), &[0; 57]).is_err());
    }
}
