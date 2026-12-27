#![forbid(unsafe_code)]

//! What the answer of an HTTP object store means to the blob port.
//!
//! The native providers differ in how a store names a missing object, and each reads that for itself. The bounds of a request
//! and the meaning of a status are the same for all of them, and are here.

use std::{
    fmt,
    num::{NonZeroU64, NonZeroUsize},
};

use rtdb_blob::{
    ObjectKey,
    error::{Error, Result},
};
use rtdb_outbound::{HttpStream, NonZeroTimeout};

/// Full object reads return a buffer through the blob port, including when the origin streams its response.
pub const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(rtdb_blob::WHOLE_OBJECT_BYTES).unwrap();
pub const REQUEST_TIMEOUT: NonZeroTimeout = NonZeroTimeout::of_secs(NonZeroU64::new(120).unwrap());

/// The text of a refusal. It alone tells a missing object from a missing container, so a `404` whose text was not read says neither.
/// Nor is a success that was cut an answer. The status of any other refusal says enough.
pub async fn refusal_text(key: &ObjectKey, response: HttpStream) -> Result<String> {
    let status = response.status().as_u16();
    match response.text().await {
        Ok(text) => Ok(text),
        Err(error) if status == 404 || status < 300 => {
            Err(Error::Remote { key: key.to_string(), message: format!("HTTP {status} whose body was not read: {error}") })
        }
        Err(_) => Ok(String::new()),
    }
}

/// A refusal as the store gave it.
#[derive(Clone, Copy, Debug)]
pub struct Refusal<'a> {
    pub status: u16,
    /// The store's own code for the refusal, where its protocol gives one.
    pub code: Option<&'a str>,
    pub body: &'a str,
}

impl fmt::Display for Refusal<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.code {
            Some(code) => write!(out, "HTTP {} ({code}): {}", self.status, self.body),
            None => write!(out, "HTTP {}: {}", self.status, self.body),
        }
    }
}

impl Refusal<'_> {
    fn remote(self, key: &ObjectKey) -> Error {
        Error::Remote { key: key.to_string(), message: self.to_string() }
    }

    /// The error of a refusal whose `404` is about the object.
    pub fn error(self, key: &ObjectKey) -> Error {
        match self.status {
            404 => Error::MissingObject(key.to_string()),
            416 => Error::InvalidRange { key: key.to_string(), start: 0, end: 0, length: 0 },
            401 | 403 => Error::PermissionDenied { key: key.to_string(), message: self.to_string() },
            429 | 503 => Error::IoLaneFull,
            _ => self.remote(key),
        }
    }

    /// The error of a failed read. A `404` says that the object is missing only where the store itself `names_missing_object`.
    pub fn read_error(self, key: &ObjectKey, names_missing_object: bool) -> Error {
        if self.status == 404 && !names_missing_object { self.remote(key) } else { self.error(key) }
    }

    /// The error of a listing that was refused. A listing asks about the container, so its `404` is never about an object.
    pub fn listing_error(self, key: &ObjectKey) -> Error {
        match self.status {
            404 => Error::Remote { key: key.to_string(), message: format!("{self} (answer to a listing)") },
            _ => self.error(key),
        }
    }

    /// The error of a failed write or cancellation. A `503` or `408` may follow the write it answers,
    /// so unlike a throttled read it proves nothing. A `404` to a write names a missing container
    /// or an ended upload rather than a conditional conflict.
    pub fn write_error(self, key: &ObjectKey) -> Error {
        match self.status {
            404 | 408 | 503 => self.remote(key),
            _ => self.error(key),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(status: u16) -> Refusal<'static> {
        Refusal { status, code: Some("Code"), body: "body" }
    }

    #[test]
    fn a_missing_object_is_reported_only_where_the_store_names_it() {
        let key = ObjectKey::new("dir/key").unwrap();
        assert!(matches!(refused(404).read_error(&key, true), Error::MissingObject(_)));
        assert!(matches!(refused(404).read_error(&key, false), Error::Remote { .. }));
        assert!(matches!(refused(404).listing_error(&key), Error::Remote { .. }));
        assert!(matches!(refused(404).write_error(&key), Error::Remote { .. }));
    }

    #[test]
    fn a_throttled_read_did_not_happen_and_a_throttled_write_is_unknown() {
        let key = ObjectKey::new("dir/key").unwrap();
        assert!(matches!(refused(503).read_error(&key, false), Error::IoLaneFull));
        for status in [408, 503] { assert!(matches!(refused(status).write_error(&key), Error::Remote { .. })); }
        assert!(matches!(refused(429).write_error(&key), Error::IoLaneFull));
    }

    #[test]
    fn a_refusal_shows_the_code_that_the_store_gave() {
        assert_eq!(refused(409).to_string(), "HTTP 409 (Code): body");
        assert_eq!(Refusal { status: 409, code: None, body: "body" }.to_string(), "HTTP 409: body");
    }
}
