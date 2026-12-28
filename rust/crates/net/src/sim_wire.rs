//! A passive byte stream. The caller supplies the decisions, timer and accounting for one endpoint.

use std::{
    future::Future, io, num::NonZeroUsize, pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Clone, Copy)]
pub enum WireOp { Read, Write }

pub enum WireStep {
    Whole,
    Fragment(NonZeroUsize),
    Stall(Pin<Box<dyn Future<Output = ()> + Send>>),
    Reset,
}

pub trait WireFaults: Send {
    fn step(&mut self, op: WireOp, offered: usize) -> WireStep;
    fn moved(&mut self, _op: WireOp, _bytes: usize) {}
}

pub struct SimWire<S> {
    stream: S,
    faults: Box<dyn WireFaults>,
    read: Option<WireStep>,
    write: Option<WireStep>,
    reset: bool,
}

impl<S> SimWire<S> {
    pub fn new(stream: S, faults: impl WireFaults + 'static) -> Self {
        Self { stream, faults: Box::new(faults), read: None, write: None, reset: false }
    }

    fn connected(&self) -> io::Result<()> {
        if self.reset { Err(io::ErrorKind::ConnectionReset.into()) } else { Ok(()) }
    }

    // Keep each direction's decision across Pending, even if the buffer changes on the next poll.
    fn capacity(&mut self, cx: &mut Context<'_>, op: WireOp, offered: usize) -> Poll<io::Result<usize>> {
        self.connected()?;
        let decision = match op {
            WireOp::Read => &mut self.read,
            WireOp::Write => &mut self.write,
        };
        loop {
            match decision.get_or_insert_with(|| self.faults.step(op, offered)) {
                WireStep::Whole => return Poll::Ready(Ok(offered)),
                WireStep::Fragment(limit) => return Poll::Ready(Ok(offered.min(limit.get()))),
                WireStep::Stall(wait) => {
                    ready!(wait.as_mut().poll(cx));
                    *decision = None;
                }
                WireStep::Reset => {
                    self.reset = true;
                    return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for SimWire<S> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let wire = self.get_mut();
        if buffer.remaining() == 0 { return Poll::Ready(Ok(())); }
        let limit = ready!(wire.capacity(cx, WireOp::Read, buffer.remaining()))?;
        let mut part = ReadBuf::new(buffer.initialize_unfilled_to(limit));
        let result = ready!(Pin::new(&mut wire.stream).poll_read(cx, &mut part));
        wire.read = None;
        result?;
        let bytes = part.filled().len();
        buffer.advance(bytes);
        if bytes != 0 { wire.faults.moved(WireOp::Read, bytes); }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for SimWire<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &[u8]) -> Poll<io::Result<usize>> {
        let wire = self.get_mut();
        if buffer.is_empty() { return Poll::Ready(Ok(0)); }
        let limit = ready!(wire.capacity(cx, WireOp::Write, buffer.len()))?;
        let result = ready!(Pin::new(&mut wire.stream).poll_write(cx, buffer.split_at(limit).0));
        wire.write = None;
        let bytes = result?;
        if bytes != 0 { wire.faults.moved(WireOp::Write, bytes); }
        Poll::Ready(Ok(bytes))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.connected()?;
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_reset_after_one_fragment_breaks_both_directions() {
        struct ResetAfterByte(bool);
        impl WireFaults for ResetAfterByte {
            fn step(&mut self, _: WireOp, _: usize) -> WireStep {
                if self.0 { WireStep::Reset } else { WireStep::Fragment(NonZeroUsize::MIN) }
            }
            fn moved(&mut self, _: WireOp, bytes: usize) { self.0 = bytes == 1; }
        }
        let (end, mut peer) = tokio::io::duplex(8);
        let mut stream = SimWire::new(end, ResetAfterByte(false));
        assert_eq!(stream.write(b"ab").await.unwrap(), 1);
        assert_eq!(peer.read_u8().await.unwrap(), b'a');
        assert_eq!(stream.write(b"b").await.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(stream.read_u8().await.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
    }
}
