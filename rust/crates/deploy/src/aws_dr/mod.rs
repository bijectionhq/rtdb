//! What a deployment on AWS asks of the services that outlive the loss of a cell: the multi-Region KMS key of a storage
//! domain ([`key_bucket`]) and the DynamoDB table of the recovery witness ([`witness_registers`]).
//!
//! Each is one port of `rtdb-domain` over one SDK client that the process made. `rtdb-s3` holds the
//! objects, and these adapters do not use it.

mod acts;
mod errors;
pub mod key_bucket;
pub mod witness_registers;
