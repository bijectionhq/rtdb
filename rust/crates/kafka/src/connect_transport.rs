use std::{borrow::Cow, collections::BTreeMap, path::Path, sync::Arc};

use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture, stream::BoxStream};
use http::{HeaderMap, Method, StatusCode};
use rdkafka::ClientConfig;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_budget::allocation::AllocationScope, rtdb_value::error::{Anomaly, Result}};
use url::Url;

use crate::{client, client_config, config};

mod environment_pattern;
mod registry;

pub type Properties = BTreeMap<String, String>;
pub type Reserve<'a> = dyn FnMut(usize) -> Result<Arc<MemoryReservation>> + 'a;
pub type ProducerTls = Box<dyn FnOnce(&mut ClientConfig, &Properties, &mut Reserve<'_>) -> Result<Vec<Arc<MemoryReservation>>> + Send>;
pub type OAuthSetup = Box<dyn FnOnce(&mut ClientConfig, &Arc<MemoryBudget>) -> Result<()> + Send>;
pub type HttpBody = BoxStream<'static, std::result::Result<Bytes, &'static str>>;
pub type HttpReply = (StatusCode, Option<u64>, HttpBody);
pub type HttpClient = Arc<dyn Fn(Method, Url, HeaderMap, Vec<u8>) -> BoxFuture<'static, std::result::Result<HttpReply, &'static str>> + Send + Sync>;

pub fn source_properties(
    bootstrap_servers: &str, properties_map: &Properties, properties_file: Option<&Path>, memory: &Arc<MemoryBudget>,
) -> Result<(Properties, Option<AllocationScope>)> {
    let captured = config::capture_client_properties(bootstrap_servers, properties_map, properties_file, memory)?;
    let mut properties = captured.values;
    for key in ["key.deserializer", "value.deserializer", "enable.auto.commit"] {
        properties.remove(key);
    }
    if let Some(scope) = &captured.allocation
        && let Cow::Owned(resolved) = config::providers::resolve(
            &properties, memory, &environment_pattern::JavaPatterns, &mut |bytes| scope.reserve(bytes),
        )?
    {
        properties = resolved;
    }
    properties.retain(|name, _| !config::providers::control_property(name));
    Ok((properties, captured.allocation))
}

pub fn resolve_producer<'a>(
    properties: &'a Properties, memory: &Arc<MemoryBudget>, reserve: &mut dyn FnMut(usize) -> Result<()>,
) -> Result<Cow<'a, Properties>> {
    config::providers::resolve(properties, memory, &environment_pattern::JavaPatterns, &mut |bytes| reserve(bytes))
}

pub fn translate_producer(properties: &Properties) -> Result<(Properties, Option<OAuthSetup>)> {
    let (properties, _, oauth) = config::native_client_properties(properties)?;
    let oauth = oauth.map(|oauth| Box::new(move |client: &mut ClientConfig, memory: &Arc<MemoryBudget>| {
        oauth.attach(client, memory)
    }) as OAuthSetup);
    Ok((properties, oauth))
}

pub fn prepare_producer(
    options: &Properties, properties: &mut Properties, reserve: &mut Reserve<'_>,
) -> Result<(ClientConfig, Option<ProducerTls>)> {
    let tls = crate::tls::NativeTls::from_java(options, &mut |bytes| reserve(bytes))?;
    if tls.is_some() {
        properties.remove("ssl.cipher.suites");
        if options.contains_key("ssl.keystore.location") || options.contains_key("ssl.keystore.key") {
            for name in ["ssl.key.location", "ssl.key.pem", "ssl.certificate.location", "ssl.certificate.pem"] {
                if properties.contains_key(name) {
                    return Err(error("dlq", "Java and native producer identities are mutually exclusive"));
                }
            }
            properties.remove("ssl.key.password");
        }
        if options.contains_key("ssl.truststore.location") || options.contains_key("ssl.truststore.certificates") {
            for name in ["ssl.ca.location", "ssl.ca.pem"] {
                if properties.contains_key(name) {
                    return Err(error("dlq", "Java and native producer trust stores are mutually exclusive"));
                }
            }
        }
    }

    let config = client_config(properties);
    let tls = tls.map(|tls| Box::new(move |client: &mut ClientConfig, properties: &Properties, reserve: &mut Reserve<'_>| {
        let tls = client::material::Configuration::capture(tls, properties, &mut |bytes| reserve(bytes))?;
        let charges = tls.reservations().cloned().collect();
        client.set_ssl_context_configurer(tls);
        Ok(charges)
    }) as ProducerTls);
    Ok((config, tls))
}

pub fn registry_http(
    options: &Properties, reserve: &mut Reserve<'_>, registry_hostname_policy: bool,
) -> Result<(HttpClient, Arc<MemoryReservation>)> {
    let (client, charge) = registry::client(options, reserve, registry_hostname_policy)?;
    let request = move |method, url, headers, body| {
        let client = client.clone();
        let reply: BoxFuture<'static, _> = Box::pin(async move {
            let response = client.request(method, url, headers, body).await.map_err(|cause| cause.0)?;
            let (status, length) = (response.status(), response.content_length());
            let stream = response.map(|chunk| chunk.map_err(|cause| cause.0)).boxed();
            Ok((status, length, stream))
        });
        reply
    };
    Ok((Arc::new(request), charge))
}

fn error(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("xtdb.kafka-connect-source/{code}"), message.to_string())
}
