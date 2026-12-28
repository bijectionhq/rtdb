//! The client half of gRPC over one connected byte stream: the stream's leaf (a dial, a TLS handshake, a relay or the
//! cell ingress) has already authenticated it, and the channel is one HTTP/2 connection over it.

use std::{io, sync::{Mutex, PoisonError}};

use hyper_util::rt::TokioIo;
use rtdb_net::NetStream;
use tonic::transport::{Channel, Endpoint, Error};

/// One HTTP/2 connection over `stream`, configured by `endpoint` (whose URI only names the calls' authority). The
/// channel never redials: once the stream ends, a call fails instead of opening another connection.
pub async fn channel(endpoint: Endpoint, stream: NetStream) -> Result<Channel, Error> {
    let stream = Mutex::new(Some(stream).filter(|_| !rtdb_buggify::buggify!("grpc::closed_channel_on_connect")));
    endpoint
        .connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let stream = stream.lock().unwrap_or_else(PoisonError::into_inner).take();
            std::future::ready(stream.map(TokioIo::new).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "The channel's one connection has closed")
            }))
        }))
        .await
}

#[cfg(test)]
mod tests {
    use rtdb_net::sim_wire::{SimWire, WireFaults, WireOp, WireStep};
    use rtdb_crypto::ConnectionProof;
    use rtdb_net::NetAddress;
    use tokio_util::sync::CancellationToken;
    use tonic::{Code, client::Grpc};
    use tonic_prost::ProstCodec;

    use super::*;
    use crate::{router::GrpcPathRouter, server::ServerDriver};

    /// The node's gRPC listener and the one gRPC client over the one deterministic pipe, every read and write cut to a
    /// single byte through a 64-byte connection: HTTP/2 framing, the router and the status trailer cross intact.
    #[tokio::test]
    async fn a_grpc_call_crosses_a_one_byte_wire() {
        struct OneByte;
        impl WireFaults for OneByte {
            fn step(&mut self, _: WireOp, _: usize) -> WireStep {
                WireStep::Fragment(std::num::NonZeroUsize::MIN)
            }
        }
        let (client, server) = tokio::io::duplex(64);
        let (client_end, server_end) = (SimWire::new(client, OneByte), SimWire::new(server, OneByte));
        let monotonic = rtdb_effects::system::monotonic();
        let (handle, driver) = ServerDriver::new(CancellationToken::new());
        let serving = tokio::spawn(driver.run(GrpcPathRouter::new(monotonic.clone())));
        let peer = NetAddress::memory("client");
        handle.serve_connection(NetStream::plain(server_end, peer.clone(), monotonic.clone()), None, ConnectionProof::Anonymous)
            .unwrap();

        let channel = channel(Endpoint::from_static("http://grpc.test"), NetStream::plain(client_end, peer, monotonic))
            .await
            .unwrap();
        let mut grpc = Grpc::new(channel);
        grpc.ready().await.unwrap();
        let path = http::uri::PathAndQuery::from_static("/rtdb.absent.v1.Absent/Call");
        let status = grpc
            .unary::<(), (), _>(tonic::Request::new(()), path, ProstCodec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented);
        assert!(status.metadata().contains_key("rtdb-error-bin"));

        drop(grpc);
        handle.shutdown();
        serving.await.unwrap().unwrap();
    }
}
