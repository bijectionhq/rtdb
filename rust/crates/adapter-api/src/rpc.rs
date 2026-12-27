//! Operations shared by the Rtdb dispatcher and clients.
use futures::{future::BoxFuture, stream::BoxStream};
use prost::{Message, Name};
use rtdb_wire::{session::v1::Capabilities, v1::sql};
use tonic::{Request, Response, Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::ProstEncoder;

use crate::{evidence::retired_wire::{Affordable, CheckedReply, CheckedReplyCodec}, v1};

pub type Answer<'a, T> = BoxFuture<'a, Result<Response<T>, Status>>;
pub type Frames<T> = BoxStream<'static, Result<T, Status>>;

/// The session executor owns SQL admission and plans. Only Rtdb owns transport dispatch.
pub trait Statements: Send + Sync {
    fn query(&self, request: Request<sql::QueryRequest>) -> Answer<'_, Frames<sql::QueryFrame>>;
    fn changes(&self, request: Request<sql::ChangesRequest>) -> Answer<'_, Frames<sql::ChangesFrame>>;
    fn transact(&self, request: Request<sql::TransactRequest>) -> Answer<'_, sql::Receipt>;
    fn tx_status(&self, request: Request<sql::TxStatusRequest>) -> Answer<'_, sql::Receipt>;
    fn capabilities(&self, caller: rtdb_wire::session::v1::EffectiveCapabilities) -> Capabilities;
}

/// Check the entire frame before extracting the result promised by the request.
pub struct Projection<W, Frame, T> {
    codec: CheckedReplyCodec<W, Frame>,
    take: fn(Frame) -> Option<T>,
}

impl<W, Frame, T> Projection<W, Frame, T> {
    pub fn new(take: fn(Frame) -> Option<T>) -> Self { Self::within(take, |_, _| true) }

    pub fn within(take: fn(Frame) -> Option<T>, affordable: Affordable) -> Self {
        Self { codec: CheckedReplyCodec::within(affordable), take }
    }
}

impl<W, Frame, T> Codec for Projection<W, Frame, T>
where
    W: Message + Send + 'static,
    Frame: Name + Default + Send + 'static,
    T: Send + 'static,
{
    type Encode = W;
    type Decode = T;
    type Encoder = ProstEncoder<W>;
    type Decoder = Projected<Frame, T>;

    fn encoder(&mut self) -> Self::Encoder { self.codec.encoder() }
    fn decoder(&mut self) -> Self::Decoder { Projected(self.codec.decoder(), self.take) }
}

pub struct Projected<Frame, T>(CheckedReply<Frame>, fn(Frame) -> Option<T>);

impl<Frame: Message + Default, T> Decoder for Projected<Frame, T> {
    type Item = T;
    type Error = Status;

    fn decode(&mut self, input: &mut DecodeBuf<'_>) -> Result<Option<T>, Status> {
        self.0.decode(input)?.map(|frame| {
            (self.1)(frame).ok_or_else(|| Status::data_loss("Rtdb reply does not match the request"))
        }).transpose()
    }
}

pub fn interest(command: v1::tables::ChangesCommand) -> v1::ChangesRequest {
    v1::ChangesRequest { request: Some(v1::changes_request::Request::Interest(command)) }
}

pub fn rows(frame: v1::QueryFrame) -> Option<v1::tables::ReadReply> {
    let v1::query_frame::Frame::Rows(rows) = frame.frame? else { return None };
    Some(rows)
}

pub fn changes(frame: v1::ChangesFrame) -> Option<v1::tables::ChangesReply> {
    let v1::changes_frame::Frame::Changes(changes) = frame.frame? else { return None };
    Some(changes)
}

pub fn batch(receipt: v1::Receipt) -> Option<v1::BatchReceipt> {
    let v1::receipt::Decision::Batch(batch) = receipt.decision? else { return None };
    Some(batch)
}
