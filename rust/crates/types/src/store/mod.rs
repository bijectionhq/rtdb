//! Validated object names and typed storage failures shared by the byte port and keys.

pub mod append;
mod error;
mod key;
pub mod hold;
pub mod page_view;
pub mod read;

pub use error::{Error, LeaseCutoff, Result, SUCCESSOR_MOVED};
pub use key::{KEY_HOME_PREFIX, ObjectKey};

pub mod scope;
pub mod writer;
