use rtdb_kafka::connect_transport;
use rtdb_kafka_connect::{PluginRegistry, transport::BrokerTransport};

pub fn broker() -> BrokerTransport {
    BrokerTransport {
        source_properties: connect_transport::source_properties,
        consumer: rtdb_kafka::client::prepare,
        resolve_producer: connect_transport::resolve_producer,
        translate_producer: connect_transport::translate_producer,
        producer: connect_transport::prepare_producer,
        parse_jaas: rtdb_kafka::config::parse_jaas,
        registry_http: connect_transport::registry_http,
    }
}

pub fn plugins() -> PluginRegistry {
    PluginRegistry::default().with_broker(broker())
}
