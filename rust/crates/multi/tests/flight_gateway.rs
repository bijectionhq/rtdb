use std::{net::SocketAddr, sync::Arc};

use arrow_flight::{HandshakeRequest, flight_service_client::FlightServiceClient};
use base64::Engine as _;
use rtdb_directory::{DeploymentRecord, Directory, MemberId, MemoryDirectory};
use rtdb_multi::{capability::CellSecret, flight_gateway, gateway::GatewayOptions};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, transport::Channel};

async fn channel(address: SocketAddr) -> Channel {
    Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap()
}

#[tokio::test]
async fn an_application_gateway_refuses_classic_flight_handshakes() {
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let mut record = DeploymentRecord::new("shop", "acme", vec![MemberId("classic".into())], 0);
    record.linearizable_reads = true;
    directory.create_deployment(record).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let options = GatewayOptions {
        capabilities: Some(Arc::new(CellSecret::new(&[7; 32]).unwrap())),
        ..Default::default()
    };
    let driver = tokio::spawn(flight_gateway::serve(listener, directory, options, cancellation.clone()));
    let mut flight = FlightServiceClient::new(channel(address).await);
    let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
    for fresh in [false, true] {
        let mut request = Request::new(futures::stream::iter([HandshakeRequest::default()]));
        request.metadata_mut().insert("x-xtdb-database", "shop".parse().unwrap());
        request.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        if fresh {
            request.metadata_mut().insert("x-rtdb-fresh-read", "1".parse().unwrap());
        }
        assert_eq!(flight.handshake(request).await.unwrap_err().code(), Code::NotFound);
    }
    cancellation.cancel();
    driver.await.unwrap().unwrap();
}
