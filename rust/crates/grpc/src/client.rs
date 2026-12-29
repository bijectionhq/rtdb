pub use rtdb_grpc_transport::client::channel;

#[cfg(test)]
mod tests {
    use bijection_sim_wire::{sim_wire_pair, WireFaults, WireOp, WireStep};
    use rtdb_crypto::ConnectionProof;
    use rtdb_net::{NetAddress, NetStream};
    use tokio_util::sync::CancellationToken;
    use tonic::{Code, client::Grpc};
    use tonic_prost::ProstCodec;

    use tonic::transport::Endpoint;
    use super::channel;
    use crate::{router::ListenerRouter, server::ServerDriver};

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
        let (client_end, server_end) = sim_wire_pair(64, std::sync::Arc::new(parking_lot::Mutex::new(OneByte)));
        let monotonic = rtdb_effects::system::monotonic();
        let (handle, driver) = ServerDriver::new(CancellationToken::new());
        let serving = tokio::spawn(driver.run(ListenerRouter::new(monotonic.clone())));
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
