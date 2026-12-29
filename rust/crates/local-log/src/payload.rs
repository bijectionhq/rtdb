//! The adapter never tracks which encrypted payloads are current.
//! The embedded projection names the live set after a successful trim.
use std::io;
use bytes::Bytes;
use logkeeper_local::PayloadError;
use zeroize::Zeroizing;

use crate::Client;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod payload_step;
use payload_step::{Refusal, is_lasting, key_held};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadId(logkeeper_local::PayloadId);

impl PayloadId {
    pub fn of(sealed: &[u8]) -> Option<Self> { logkeeper_local::PayloadId::of(sealed).map(Self) }
}

pub struct SealedPayload {
    pub id: PayloadId,
    pub bytes: Bytes,
}

fn refusal(error: &PayloadError) -> Refusal {
    match error {
        PayloadError::Damaged => Refusal::Damaged,
        PayloadError::Erased => Refusal::Erased,
        PayloadError::Full => Refusal::Full,
        PayloadError::Keyring(_) => Refusal::Keyring,
    }
}

fn custody(error: PayloadError) -> io::Error {
    let kind = if is_lasting(refusal(&error)) { io::ErrorKind::InvalidData } else { io::ErrorKind::Other };
    io::Error::new(kind, error)
}

impl Client {
    pub fn seal(&self, name: String, plain: Zeroizing<Vec<u8>>) -> io::Result<SealedPayload> {
        let sealed = self.run(move |log| async move { log.seal_payload(&name, &plain).await })?.map_err(custody)?;
        Ok(SealedPayload { id: PayloadId(sealed.id), bytes: sealed.bytes })
    }

    pub fn unseal(&self, name: String, sealed: Bytes) -> io::Result<Zeroizing<Vec<u8>>> {
        self.run(move |log| async move { log.open_payload(&name, &sealed).await })?.map_err(custody)
    }

    pub fn retain(&self, ids: &[PayloadId]) -> io::Result<()> {
        let kept: Vec<_> = ids.iter().map(|id| id.0).collect();
        self.run(move |log| async move { log.retain_payloads(&kept).await })?.map_err(custody)
    }

    pub fn rekey(&self, key: bijection_effects::Key32) -> io::Result<()> {
        self.run(move |log| async move { log.rekey(key).await })?.map(|_| ()).map_err(io::Error::other)
    }

    pub fn holds_key(&self, sealed: Bytes) -> io::Result<bool> {
        let opened = self.run(move |log| async move { log.open_payload("another name", &sealed).await })?;
        key_held(opened.map(drop).map_err(|error| (refusal(&error), error))).map_err(custody)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_local::LocalError;

    use super::*;

    #[test]
    fn only_a_refusal_that_lasts_is_told_as_invalid_data() {
        for lasting in [PayloadError::Damaged, PayloadError::Erased] {
            assert_eq!(custody(lasting).kind(), io::ErrorKind::InvalidData);
        }
        for passing in [PayloadError::Full, PayloadError::Keyring(LocalError::KeeperHeld)] {
            assert_eq!(custody(passing).kind(), io::ErrorKind::Other);
        }
    }
}
