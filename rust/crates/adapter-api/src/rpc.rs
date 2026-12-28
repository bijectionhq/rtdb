//! Operations shared by the Rtdb dispatcher and clients.
use futures::{future::BoxFuture, stream::BoxStream};
use tonic::{Request, Response, Status};

use crate::v1;

pub type Answer<'a, T> = BoxFuture<'a, Result<Response<T>, Status>>;
pub type Frames<T> = BoxStream<'static, Result<T, Status>>;

/// The session executor owns SQL admission and plans. Only Rtdb owns transport dispatch.
pub trait Statements: Send + Sync {
    fn query(&self, request: Request<v1::QueryRequest>) -> Answer<'_, Frames<v1::QueryFrame>>;
    fn changes(&self, request: Request<v1::ChangesScan>) -> Answer<'_, Frames<v1::ChangesFrame>>;
    fn transact(&self, request: Request<v1::TransactRequest>) -> Answer<'_, v1::Receipt>;
    fn tx_status(&self, request: Request<v1::TxStatusRequest>) -> Answer<'_, v1::Receipt>;
    fn advertise(&self, offered: &mut v1::Capabilities);
}
