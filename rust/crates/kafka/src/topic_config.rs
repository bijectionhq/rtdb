use std::collections::{BTreeMap, BTreeSet};

use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, OwnedResourceSpecifier, ResourceSpecifier},
    client::DefaultClientContext,
};
use rtdb_types::{Anomaly, Result};

use crate::transport_error;

pub(super) const RETENTION: [(&str, &str); 3] = [
    ("cleanup.policy", "delete"),
    ("retention.ms", "-1"),
    ("retention.bytes", "-1"),
];

const MINIMUM_IN_SYNC: usize = 2;

struct TopicDurability {
    min_in_sync: usize,
    bounded_flush: bool,
}

pub(super) fn check_acknowledgements(client: &ClientConfig) -> Result<()> {
    for key in ["acks", "request.required.acks"] {
        if client
            .get(key)
            .is_some_and(|acks| !matches!(acks, "all" | "-1"))
        {
            return Err(Anomaly::incorrect(
                "xtdb.kafka/invalid-config",
                "RTDB requires Kafka producer acks=all",
            ));
        }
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
    if durability.bounded_flush {
        return Ok(());
    }
    let racks = futures::future::try_join_all(replicas.iter().map(|&id| async move {
        let mut resources = admin
            .describe_configs([&ResourceSpecifier::Broker(id)], request)
            .await
            .map_err(|error| transport_error(topic, error))?;
        let resource = resources
            .pop()
            .and_then(std::result::Result::ok)
            .filter(|resource| {
                resources.is_empty() && resource.specifier == OwnedResourceSpecifier::Broker(id)
            });
        let rack = resource
            .and_then(|resource| {
                resource
                    .get("broker.rack")
                    .and_then(|entry| entry.value.clone())
            })
            .filter(|rack| !rack.trim().is_empty())
            .ok_or_else(|| {
                invalid("Kafka must report every assigned broker rack when flush is unbounded")
            })?;
        Ok::<_, Anomaly>(rack)
    }))
    .await?;
    if !racks_cover_minimum(racks.iter().map(String::as_str), durability.min_in_sync) {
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
    if assigned.len() != replicas.len()
        || available.len() != isr.len()
        || !available.is_subset(&assigned)
        || available.len() < min_in_sync
    {
        return Err(invalid(
            "Kafka has too few observed in-sync replicas to meet the configured minimum",
        ));
    }
    let bounded_flush = ["flush.messages", "flush.ms"].into_iter().any(|key| {
        get(key)
            .and_then(|value| value.parse::<i64>().ok())
            .is_some_and(|bound| (1..i64::MAX).contains(&bound))
    });
    Ok(TopicDurability {
        min_in_sync,
        bounded_flush,
    })
}

fn racks_cover_minimum<'a>(racks: impl IntoIterator<Item = &'a str>, min_in_sync: usize) -> bool {
    let mut by_rack = BTreeMap::new();
    for rack in racks {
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
            topic_durability(|key| values.get(key).copied(), &[1, 2], &[1, 2])
        };
        assert!(validate(&config).unwrap().bounded_flush);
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
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2], &[1]).is_err());
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2], &[1, 1]).is_err());
        assert!(topic_durability(|key| config.get(key).copied(), &[1, 2], &[1, 3]).is_err());
    }

    #[test]
    fn topic_config_requires_each_eligible_isr_to_span_racks_or_flush() {
        let mut config = BTreeMap::from([
            ("cleanup.policy", "delete"),
            ("retention.ms", "-1"),
            ("retention.bytes", "-1"),
            ("unclean.leader.election.enable", "false"),
            ("min.insync.replicas", "2"),
            ("flush.messages", "9223372036854775807"),
            ("flush.ms", "0"),
        ]);
        let validate = |values: &BTreeMap<&str, &str>| {
            topic_durability(|key| values.get(key).copied(), &[1, 2, 3], &[1, 3]).unwrap()
        };
        let durability = validate(&config);
        assert!(!durability.bounded_flush);
        assert!(!racks_cover_minimum(
            ["a", "a", "b"],
            durability.min_in_sync
        ));
        assert!(racks_cover_minimum(["a", "b", "c"], durability.min_in_sync));
        config.insert("flush.ms", "50");
        assert!(validate(&config).bounded_flush);
    }

    #[test]
    fn topic_config_checks_both_acknowledgement_property_names() {
        let mut client = ClientConfig::new();
        check_acknowledgements(&client).unwrap();
        client.set("acks", "all");
        client.set("request.required.acks", "-1");
        check_acknowledgements(&client).unwrap();
        for key in ["acks", "request.required.acks"] {
            let mut weaker = client.clone();
            weaker.set(key, "1");
            assert!(check_acknowledgements(&weaker).is_err());
        }
    }
}
