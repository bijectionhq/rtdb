//! The receipt channel of one queued writer request.

use std::task::{Context, Poll};

use rtdb_tx::transact::Receipt;
use rtdb_value::error::Result;
use tokio::sync::oneshot;

/// Where a request's answer goes: a transaction's receipt.
pub(crate) enum Reply {
    Receipt(oneshot::Sender<Result<Receipt>>),
    Tracked(Box<dyn TrackedReply>),
}

pub(crate) trait TrackedReply: Send {
    fn is_closed(&self) -> bool;
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()>;
    fn send(self: Box<Self>, answer: Result<Receipt>);
}

impl Reply {
    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::Receipt(sender) => sender.is_closed(),
            Self::Tracked(reply) => reply.is_closed(),
        }
    }

    pub(crate) fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match self {
            Self::Receipt(sender) => sender.poll_closed(cx),
            Self::Tracked(reply) => reply.poll_closed(cx),
        }
    }

    pub(crate) fn send(self, answer: Result<Receipt>) {
        match self {
            Self::Receipt(sender) => drop(sender.send(answer)),
            Self::Tracked(reply) => reply.send(answer),
        }
    }
}
