use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use futures::{future::BoxFuture, stream::BoxStream};
use http::{HeaderMap, Method, StatusCode};
use rdkafka::ClientConfig;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_budget::allocation::AllocationScope, rtdb_value::error::Result};
use url::Url;

pub type Properties = BTreeMap<String, String>;
pub type Reserve<'a> = dyn FnMut(usize) -> Result<Arc<MemoryReservation>> + 'a;
pub type ProducerTls = Box<dyn FnOnce(&mut ClientConfig, &Properties, &mut Reserve<'_>) -> Result<Vec<Arc<MemoryReservation>>> + Send>;
pub type OAuthSetup = Box<dyn FnOnce(&mut ClientConfig, &Arc<MemoryBudget>) -> Result<()> + Send>;
pub type HttpBody = BoxStream<'static, std::result::Result<Bytes, &'static str>>;
pub type HttpReply = (StatusCode, Option<u64>, HttpBody);
pub type HttpClient = Arc<dyn Fn(Method, Url, HeaderMap, Vec<u8>) -> BoxFuture<'static, std::result::Result<HttpReply, &'static str>> + Send + Sync>;

pub type SourceProperties = fn(&str, &Properties, Option<&std::path::Path>, &Arc<MemoryBudget>) -> Result<(Properties, Option<AllocationScope>)>;
pub type PrepareConsumer = fn(&Properties, &Arc<MemoryBudget>) -> Result<ClientConfig>;
pub type ResolveProducer = for<'a> fn(&'a Properties, &Arc<MemoryBudget>, &mut dyn FnMut(usize) -> Result<()>) -> Result<Cow<'a, Properties>>;
pub type TranslateProducer = fn(&Properties) -> Result<(Properties, Option<OAuthSetup>)>;
pub type PrepareProducer = fn(&Properties, &mut Properties, &mut Reserve<'_>) -> Result<(ClientConfig, Option<ProducerTls>)>;
pub type ParseJaas = fn(&str) -> Result<(String, Properties)>;
pub type RegistryHttp = fn(&Properties, &mut Reserve<'_>, bool) -> Result<(HttpClient, Arc<MemoryReservation>)>;

#[derive(Clone, Copy)]
pub struct BrokerTransport {
    pub source_properties: SourceProperties,
    pub consumer: PrepareConsumer,
    pub resolve_producer: ResolveProducer,
    pub translate_producer: TranslateProducer,
    pub producer: PrepareProducer,
    pub parse_jaas: ParseJaas,
    pub registry_http: RegistryHttp,
}

#[cfg(test)]
pub(crate) fn test_broker() -> BrokerTransport {
    let broker = rtdb_testkit::kafka_connect::broker();
    BrokerTransport {
        source_properties: broker.source_properties,
        consumer: broker.consumer,
        resolve_producer: broker.resolve_producer,
        translate_producer: broker.translate_producer,
        producer: broker.producer,
        parse_jaas: broker.parse_jaas,
        registry_http: broker.registry_http,
    }
}
