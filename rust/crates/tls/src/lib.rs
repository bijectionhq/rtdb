//! TLS key material and certificate path validation.
//! The runtime reads key material as PEM only; a Java keystore is converted offline by `rtdb-source-import`.
pub mod pem;
pub mod validation;
pub mod errors;
