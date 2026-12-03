use std::collections::{BTreeMap, BTreeSet};

use rdkafka::{
    ClientConfig,
    admin::{
        AdminClient, AdminOptions, NewTopic, OwnedResourceSpecifier, ResourceSpecifier,
        TopicReplication,
    },
    client::DefaultClientContext,
};
use rtdb_types::{Anomaly, Result};

use crate::transport_error;

pub(super) const RETENTION: [(&str, &str); 3] = [
    ("cleanup.policy", "delete"),
    ("retention.ms", "-1"),
    ("retention.bytes", "-1"),
];

const DEFAULT_REPLICATION_FACTOR: i32 = 3;
const MINIMUM_IN_SYNC: usize = 2;

pub(super) fn new_topic(name: &str) -> NewTopic<'_> {
    let mut topic = NewTopic::new(name, 1, TopicReplication::Fixed(DEFAULT_REPLICATION_FACTOR))
        .set("message.timestamp.type", "LogAppendTime")
        .set("min.insync.replicas", "2")
        .set("unclean.leader.election.enable", "false")
        .set("flush.messages", "1");
    for (key, value) in RETENTION {
        topic = topic.set(key, value);
    }
    topic
}

struct TopicDurability {
    min_in_sync: usize,
    message_flush: bool,
    flush_ms: Option<i64>,
}

struct BrokerDurability {
    rack: Option<String>,
    flush_check_ms: Option<i64>,
}

impl TopicDurability {
    fn brokers_cover(&self, brokers: &[BrokerDurability]) -> bool {
        let scheduled_flush = self.flush_ms.is_some_and(|flush_ms| {
            !brokers.is_empty()
                && brokers.iter().all(|broker| {
                    broker.flush_check_ms.is_some_and(|interval| {
                        flush_ms
                            .checked_add(interval)
                            .is_some_and(|bound| bound < i64::MAX)
                    })
                })
        });
        scheduled_flush
            || racks_cover_minimum(
                brokers.iter().map(|broker| broker.rack.as_deref()),
                self.min_in_sync,
            )
    }
}

pub(super) fn check_acknowledgements(
    client: &ClientConfig,
    overridden: Option<&str>,
) -> Result<()> {
    let acknowledgement_values = [
        client.get("acks"),
        client.get("request.required.acks"),
        overridden,
    ];
    if acknowledgement_values
        .into_iter()
        .flatten()
        .any(|acks| !matches!(acks, "all" | "-1"))
    {
        return Err(Anomaly::incorrect(
            "xtdb.kafka/invalid-config",
            "RTDB requires Kafka producer acks=all",
        ));
    }
    Ok(())
}

pub(super) async fn admit(
    admin: &AdminClient<DefaultClientContext>,
    request: &AdminOptions,
    topic: &str,
    replicas: &[i32],
    isr: &[i32],
) -> Result<()> {
    let resources = admin
        .describe_configs([&ResourceSpecifier::Topic(topic)], request)
        .await
        .map_err(|error| transport_error(topic, error))?;
    let [Ok(config)] = resources.as_slice() else {
        return Err(invalid(
            "Kafka did not report the effective topic configuration",
        ));
    };
    if !matches!(&config.specifier, OwnedResourceSpecifier::Topic(name) if name == topic) {
        return Err(invalid("Kafka reported configuration for another topic"));
    }
    let durability = topic_durability(
        |key| config.get(key).and_then(|entry| entry.value.as_deref()),
        replicas,
        isr,
    )?;
    if durability.message_flush {
        return Ok(());
    }
    let brokers = futures::future::try_join_all(replicas.iter().map(|&id| async move {
        let mut resources = admin
            .describe_configs([&ResourceSpecifier::Broker(id)], request)
            .await
            .map_err(|error| transport_error(topic, error))?;
        let config = resources
            .pop()
            .and_then(std::result::Result::ok)
            .filter(|resource| {
                resources.is_empty() && resource.specifier == OwnedResourceSpecifier::Broker(id)
            })
            .ok_or_else(|| invalid("Kafka did not report configuration for an assigned broker"))?;
        let rack = config
            .get("broker.rack")
            .and_then(|entry| entry.value.clone())
            .filter(|rack| !rack.trim().is_empty());
        let flush_check_ms = finite_setting(
            config
                .get("log.flush.scheduler.interval.ms")
                .and_then(|entry| entry.value.as_deref()),
            1,
        );
        Ok::<_, Anomaly>(BrokerDurability {
            rack,
            flush_check_ms,
        })
    }))
    .await?;
    if !durability.brokers_cover(&brokers) {
        return Err(invalid(
            "Kafka needs rack-diverse acknowledgements or a finite flush bound",
        ));
    }
    Ok(())
}

fn topic_durability<'a>(
    get: impl Fn(&str) -> Option<&'a str>,
    replicas: &[i32],
    isr: &[i32],
) -> Result<TopicDurability> {
    for (key, required) in RETENTION
        .into_iter()
        .chain([("unclean.leader.election.enable", "false")])
    {
        if get(key) != Some(required) {
            return Err(invalid(format!(
                "RTDB requires effective Kafka topic {key}={required}"
            )));
        }
    }
    let min_in_sync = get("min.insync.replicas")
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|minimum| *minimum >= MINIMUM_IN_SYNC)
        .ok_or_else(|| invalid("RTDB requires Kafka min.insync.replicas >= 2"))?;
    let assigned: BTreeSet<_> = replicas.iter().copied().collect();
    let available: BTreeSet<_> = isr.iter().copied().collect();
    if assigned.len() < DEFAULT_REPLICATION_FACTOR as usize {
        return Err(invalid(format!(
            "RTDB requires at least {DEFAULT_REPLICATION_FACTOR} assigned Kafka replicas",
        )));
    }
    if assigned.len() != replicas.len()
        || available.len() != isr.len()
        || !available.is_subset(&assigned)
        || available.len() < min_in_sync
    {
        return Err(invalid(
            "Kafka has too few observed in-sync replicas to meet the configured minimum",
        ));
    }
    Ok(TopicDurability {
        min_in_sync,
        message_flush: finite_setting(get("flush.messages"), 1).is_some(),
        flush_ms: finite_setting(get("flush.ms"), 0),
    })
}

fn finite_setting(value: Option<&str>, minimum: i64) -> Option<i64> {
    value
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|bound| (minimum..i64::MAX).contains(bound))
}

fn racks_cover_minimum<'a>(
    racks: impl IntoIterator<Item = Option<&'a str>>,
    min_in_sync: usize,
) -> bool {
    let mut by_rack = BTreeMap::new();
    for rack in racks {
        let Some(rack) = rack else {
            return false;
        };
        *by_rack.entry(rack).or_insert(0) += 1;
    }
    !by_rack.is_empty() && by_rack.values().all(|count| *count < min_in_sync)
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("xtdb.kafka/invalid-topic", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_config_provisions_the_default_durability_profile() {
        let topic = new_topic("ordered-journal");
        assert_eq!(topic.num_partitions, 1);
        assert!(matches!(topic.replication, TopicReplication::Fixed(3)));
        let config: BTreeMap<_, _> = topic.config.into_iter().collect();
        assert_eq!(config["message.timestamp.type"], "LogAppendTime");
        assert_eq!(config["flush.messages"], "1");
        let get = |key: &str| config.get(key).copied();
        assert!(
            topic_durability(get, &[1, 2, 3], &[1, 2])
                .unwrap()
                .message_flush
        );
        assert!(topic_durability(get, &[1, 2], &[1, 2]).is_err());
    }

    #[test]
    fn topic_config_refuses_missing_and_unsafe_broker_settings() {
        let config = BTreeMap::from([
            ("cleanup.policy", "delete"),
            ("retention.ms", "-1"),
            ("retention.bytes", "-1"),
            ("unclean.leader.election.enable", "false"),
            ("min.insync.replicas", "2"),
            ("flush.messages", "1"),
        ]);
        let validate = |values: &BTreeMap<&str, &str>| {
            topic_durability(|key| values.get(key).copied(), &[1, 2, 3], &[1, 2])
        };
        assert!(validate(&config).unwrap().message_flush);
        for (key, value) in [
            ("cleanup.policy", "compact,delete"),
            ("retention.ms", "604800000"),
            ("retention.bytes", "600"),
            ("unclean.leader.election.enable", "true"),
            ("min.insync.replicas", "1"),
        ] {
            let mut unsafe_config = config.clone();
            unsafe_config.insert(key, value);
            assert!(validate(&unsafe_config).is_err(), "{key}={value}");
            unsafe_config.remove(key);
            assert!(validate(&unsafe_config).is_err(), "missing {key}");
        }
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2, 3], &[1]).is_err());
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2, 3], &[1, 1]).is_err());
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2, 3], &[1, 4]).is_err());
    }

    #[test]
    fn topic_config_requires_each_eligible_isr_to_span_racks_or_flush() {
        let durability = TopicDurability {
            min_in_sync: 2,
            message_flush: false,
            flush_ms: None,
        };
        let broker = |rack: &str| BrokerDurability {
            rack: Some(rack.to_owned()),
            flush_check_ms: None,
        };
        assert!(!durability.brokers_cover(&[broker("a"), broker("a"), broker("b")]));
        assert!(durability.brokers_cover(&[broker("a"), broker("b"), broker("c")]));
    }

    #[test]
    fn topic_config_requires_a_finite_flush_scheduler_on_every_assigned_broker() {
        let config = BTreeMap::from([
            ("cleanup.policy", "delete"),
            ("retention.ms", "-1"),
            ("retention.bytes", "-1"),
            ("unclean.leader.election.enable", "false"),
            ("min.insync.replicas", "2"),
            ("flush.messages", "9223372036854775807"),
            ("flush.ms", "50"),
        ]);
        let durability =
            topic_durability(|key| config.get(key).copied(), &[1, 2, 3], &[1, 3]).unwrap();
        let broker = |setting| BrokerDurability {
            rack: None,
            flush_check_ms: finite_setting(setting, 1),
        };
        assert!(!durability.message_flush);
        for scheduler in [
            None,
            Some("0"),
            Some("9223372036854775807"),
            Some("9223372036854775806"),
        ] {
            assert!(!durability.brokers_cover(&[
                broker(Some("10")),
                broker(scheduler),
                broker(Some("20"))
            ]));
        }
        assert!(durability.brokers_cover(&[
            broker(Some("10")),
            broker(Some("15")),
            broker(Some("20"))
        ]));
    }

    #[test]
    fn topic_config_checks_both_acknowledgement_property_names() {
        let mut client = ClientConfig::new();
        check_acknowledgements(&client, None).unwrap();
        client.set("acks", "all");
        client.set("request.required.acks", "-1");
        check_acknowledgements(&client, None).unwrap();
        assert!(check_acknowledgements(&client, Some("1")).is_err());
        for key in ["acks", "request.required.acks"] {
            let mut weaker = client.clone();
            weaker.set(key, "1");
            assert!(check_acknowledgements(&weaker, None).is_err());
        }
    }
}
