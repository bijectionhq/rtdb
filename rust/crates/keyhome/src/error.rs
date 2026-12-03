use std::fmt;

/// Why a key-home operation failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// A conditional write lost to a concurrent one.
    Conflict,
    /// Retries ran out under contention; retry later.
    Busy(String),
    /// A bucket keeps object versions, so a deleted key would survive in it.
    Versioned(String),
    /// A bucket or KMS could not be reached, or did not acknowledge; the operation may or may not have taken effect.
    Unavailable(String),
    /// Stored bytes do not decode or authenticate.
    Corrupt(String),
    /// A format this build does not read.
    Unsupported(String),
    /// A leaf whose key was punctured, or outside the format's widths.
    Punctured,
    /// A caller asked for something the format cannot hold.
    Invalid(String),
    /// The lineage's key was destroyed with its last fork family member, and is never created again.
    Destroyed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => write!(f, "a concurrent write changed the key object"),
            Self::Busy(message) => write!(f, "busy: {message}"),
            Self::Versioned(bucket) => write!(f, "the key-home bucket {bucket} keeps object versions"),
            Self::Unavailable(message) => write!(f, "unavailable: {message}"),
            Self::Corrupt(message) => write!(f, "corrupt key object: {message}"),
            Self::Unsupported(message) => write!(f, "unsupported: {message}"),
            Self::Punctured => write!(f, "the page key was punctured"),
            Self::Invalid(message) => write!(f, "invalid: {message}"),
            Self::Destroyed => write!(f, "the lineage was destroyed"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
