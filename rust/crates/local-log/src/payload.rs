//! The adapter never tracks which encrypted payloads are current.
//! The embedded projection names the live set after a successful trim.
use std::io;
use bytes::Bytes;
use logkeeper_local::PayloadError;
use zeroize::Zeroizing;

use crate::Client;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadId(logkeeper_local::PayloadId);

impl PayloadId {
    pub fn of(sealed: &[u8]) -> Option<Self> { logkeeper_local::PayloadId::of(sealed).map(Self) }
}

pub struct SealedPayload {
    pub id: PayloadId,
    pub bytes: Bytes,
}

fn custody(error: PayloadError) -> io::Error {
    let kind = match &error {
        PayloadError::Damaged | PayloadError::Erased => io::ErrorKind::InvalidData,
        PayloadError::Full | PayloadError::Keyring(_) => io::ErrorKind::Other,
    };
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
        match self.run(move |log| async move { log.open_payload("another name", &sealed).await })? {
            Ok(_) | Err(PayloadError::Damaged) => Ok(true),
            Err(PayloadError::Erased) => Ok(false),
            Err(error) => Err(custody(error)),
        }
    }
}
