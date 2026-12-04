use arrow_flight::{Action, flight_service_client::FlightServiceClient};
use bytes::Bytes;
use futures::TryStreamExt;
use tonic::{Request, Status, metadata::MetadataMap, transport::Channel};

pub(super) const STORE_RELEASE_HEADER: &str = "x-rtdb-store-release";

pub(super) struct Client {
    pub(super) client: FlightServiceClient<Channel>,
    pub(super) headers: MetadataMap,
}

impl Client {
    pub(super) fn request<T>(&self, value: T) -> Request<T> { let mut request = Request::new(value); *request.metadata_mut() = self.headers.clone(); request }
    pub(super) async fn action(&mut self, name: &str, body: Bytes) -> std::result::Result<Vec<arrow_flight::Result>, Status> {
        let request = self.request(Action { r#type: name.into(), body }); self.client.do_action(request).await?.into_inner().try_collect().await
    }
}

pub(super) async fn connect_linked_store_channel(channel: Channel, database: Option<&'static str>) -> Client {
    let mut client = Client { client: FlightServiceClient::new(channel), headers: MetadataMap::new() };
    let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
    request.metadata_mut().insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
    if let Some(database) = database {
        let header = tonic::metadata::MetadataValue::from_static(database);
        request.metadata_mut().insert("x-xtdb-database", header.clone());
        client.headers.insert("x-xtdb-database", header);
    }
    let release = tonic::metadata::MetadataValue::from_static(::store::CONTRACT_VERSION);
    request.metadata_mut().insert(STORE_RELEASE_HEADER, release.clone());
    let reply = client.client.handshake(request).await.unwrap();
    assert_eq!(reply.metadata().get_all(STORE_RELEASE_HEADER).iter().collect::<Vec<_>>(), [&release]);
    client.headers.insert("authorization", reply.metadata().get("authorization").unwrap().clone());
    assert!(reply.into_inner().message().await.unwrap().is_none());
    client
}
