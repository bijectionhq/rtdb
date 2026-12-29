//! The adapter admits reply fields against the union of adapter and core wire schemas.

use prost::Name;
use tonic::Status;
use super::{Check, Walked, check, schema};

pub use rtdb_wire::reply::Affordable;
pub type CheckedReplyCodec<W, R> = rtdb_wire::reply::CheckedReplyCodec<W, R, AdapterFields>;
pub type CheckedReply<R> = rtdb_wire::reply::CheckedReply<R, AdapterFields>;

#[derive(Clone)]
pub struct AdapterFields;

impl rtdb_wire::reply::ReplyFields for AdapterFields {
    type Schema = super::MessageSchema;

    fn schema<R: Name>() -> Result<&'static Self::Schema, Status> {
        schema::<R>()
    }

    fn check(bytes: &[u8], schema: &'static Self::Schema) -> Result<Walked, Status> {
        check(bytes, schema, Check::Reply)
    }
}
