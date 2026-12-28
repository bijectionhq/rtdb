//! Passive stream fault decorator over any [`Network`], constructible only from
//! [`Consultation`] (Pass O §3.2, N10(b)). Its streams run over the one deterministic pipe
//! (`bijection_sim_wire::SimWire`) with the consultation as the pipe's fault source.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_sim_wire::{SimWire, WireFaults, WireOp, WireStep};
use rtdb_effects::deterministic::{Consultation, ProcessIdentity, StreamDecision, StreamSite};
use bijection_effects::Monotonic;
use rtdb_value::error::{Anomaly, Result};

use crate::{BoundListener, NetAddress, NetStream, Network};

/// Passive [`Network`] decorator consulting [`Consultation`] on bind, accept, resolve, dial, read, and write.
pub struct Faulty<N> {
    inner: N,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<N> Faulty<N> {
    pub fn new(inner: N, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }
}

struct FaultyListener {
    inner: Box<dyn BoundListener>,
    consultation: Consultation,
    process: ProcessIdentity,
}

#[async_trait]
impl BoundListener for FaultyListener {
    fn local_addr(&self) -> NetAddress {
        self.inner.local_addr()
    }

    async fn accept(&mut self) -> Result<NetStream> {
        let site = StreamSite::new("network", "accept", self.inner.local_addr().to_string());
        if self
            .consultation
            .consult_stream_async(&self.process, &site)
            .await
        {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::STREAM_SEVERED, "Deterministic fault severed accepted stream"));
        }
        let stream = self.inner.accept().await?;
        Ok(wrap_stream(stream, self.consultation.clone(), self.process.clone()))
    }
}

#[async_trait]
impl<N: Network + Send + Sync> Network for Faulty<N> {
    fn monotonic(&self) -> &Arc<dyn Monotonic> {
        self.inner.monotonic()
    }

    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>> {
        let site = StreamSite::new("network", "bind", addr.to_string());
        if self
            .consultation
            .consult_stream_async(&self.process, &site)
            .await
        {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::STREAM_SEVERED, format!("Deterministic fault severed bind on {addr}")));
        }
        let listener = self.inner.bind(addr).await?;
        Ok(Box::new(FaultyListener {
            inner: listener,
            consultation: self.consultation.clone(),
            process: self.process.clone(),
        }))
    }

    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream> {
        let start = self.monotonic().now();
        let site = StreamSite::new("network", "dial", addr.to_string());
        self.pass_site(&site, within, crate::errors::DIAL_FAILED).await?;
        let remaining = within.saturating_sub(self.monotonic().now() - start);
        let stream = self.inner.dial(addr, remaining).await?;
        Ok(wrap_stream(stream, self.consultation.clone(), self.process.clone()))
    }

    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
        let start = self.monotonic().now();
        let site = StreamSite::new("network", "resolve", format!("{host}:{port}"));
        self.pass_site(&site, within, crate::errors::RESOLVE_FAILED).await?;
        let remaining = within.saturating_sub(self.monotonic().now() - start);
        self.inner.resolve(host, port, remaining).await
    }
}

impl<N: Network> Faulty<N> {
    async fn pass_site(&self, site: &StreamSite, within: Duration, deadline_code: rtdb_value::error::Code) -> Result<()> {
        let consulted = self.consultation.consult_stream_async(&self.process, site);
        match crate::timeout(self.monotonic().as_ref(), within, consulted).await {
            Some(false) => Ok(()),
            Some(true) => Err(Anomaly::from_code(crate::errors::STREAM_SEVERED, "Deterministic network fault severed operation")),
            None => Err(Anomaly::from_code(deadline_code, "Network operation timed out")),
        }
    }
}

/// Drops the one deterministic pipe under `stream`, its reads and writes decided by `consultation`.
fn wrap_stream(mut stream: NetStream, consultation: Consultation, process: ProcessIdentity) -> NetStream {
    let consulted = Consulted {
        peer_label: stream.peer.to_string(),
        clock: stream.monotonic.clone(),
        consultation,
        process,
        read_stalled: false,
        write_stalled: false,
    };
    stream.inner = Box::new(SimWire::new(stream.inner, Arc::new(parking_lot::Mutex::new(consulted))));
    stream
}

/// The [`Consultation`] fault plan as the pipe's source, for one end of a stream: `Delay` is a stall on the
/// deterministic monotonic clock, `Fragment` caps the operation, and `Sever` resets this end for good.
struct Consulted {
    peer_label: String,
    clock: Arc<dyn Monotonic>,
    consultation: Consultation,
    process: ProcessIdentity,
    read_stalled: bool,
    write_stalled: bool,
}

impl WireFaults for Consulted {
    fn step(&mut self, op: WireOp, _offered: usize) -> WireStep {
        let (name, stalled) = match op {
            WireOp::Read => ("read", &mut self.read_stalled),
            WireOp::Write => ("write", &mut self.write_stalled),
        };
        let site = StreamSite::new("network", name, self.peer_label.clone());
        match self.consultation.consult_stream(&self.process, &site) {
            StreamDecision::Proceed => {
                *stalled = false;
                WireStep::Whole
            }
            StreamDecision::Fragment(max_bytes) => {
                *stalled = false;
                WireStep::Fragment(NonZeroUsize::new(max_bytes).unwrap_or(NonZeroUsize::MIN))
            }
            StreamDecision::Delay(within) => {
                if std::mem::replace(stalled, true) {
                    *stalled = false;
                    WireStep::Whole
                } else {
                    let clock = self.clock.clone();
                    WireStep::Stall(Box::pin(async move { clock.sleep(within).await }))
                }
            }
            StreamDecision::Sever => {
                *stalled = false;
                WireStep::Reset
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_reset_after_one_fragment_breaks_both_directions() {
        struct ResetAfterByte(bool);
        impl WireFaults for ResetAfterByte {
            fn step(&mut self, _: WireOp, _: usize) -> WireStep {
                if self.0 { WireStep::Reset } else { WireStep::Fragment(NonZeroUsize::MIN) }
            }
            fn moved(&mut self, transfer: bijection_sim_wire::WireTransfer) { self.0 = transfer.bytes == 1; }
        }
        let (end, mut peer) = tokio::io::duplex(8);
        let mut stream = SimWire::new(end, Arc::new(parking_lot::Mutex::new(ResetAfterByte(false))));
        assert_eq!(stream.write(b"ab").await.unwrap(), 1);
        assert_eq!(peer.read_u8().await.unwrap(), b'a');
        assert_eq!(stream.write(b"b").await.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(stream.read_u8().await.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
    }
}
