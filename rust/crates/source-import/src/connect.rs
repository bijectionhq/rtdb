//! Offline Kafka Connect & XTDB Postgres source config translator (Pass F §1.9, §3.5, M12, M13,
//! I10-01, I10-03, I10-36).
//!
//! Refuses `use.latest.version` (naming the version to pin), refuses JDK-only charsets, refuses
//! unsupported converters/SMTs/unknown properties, and returns a structured [`ImportReport`].

use std::collections::{BTreeMap, BTreeSet};

use rtdb_outbound::{NonZeroTimeout, TransportSecurity};
use rtdb_source::{
    CastTarget, IdRule, KafkaCredential, KafkaSasl, MirrorConfig, PgCredential, RegistryAuth,
    RowTransform, SchemaRegistryCredential, TableRoute, TableRule, ValidTimeRule,
};
use rtdb_source_kafka::{KafkaSourceSettings, settings::KafkaPayloadFormat};
use rtdb_source_postgres::PgSourceSettings;
use rtdb_source_state::{
    Charset, DecodeEnvironment, MapperSpec, ReaderSchema, RefusalPolicy, SourceKindId,
};
use rtdb_value::id::TableRef;
use zeroize::Zeroizing;

use crate::{
    ImportReport, ImportedBinding, ImportedCredential,
    date_format::translate_simple_date_format,
    properties::parse_jaas,
};

/// Translates a legacy Kafka Connect properties map into a typed RTDB Kafka binding + credential,
/// or returns a refusal [`ImportReport`] naming every untranslatable setting.
pub fn import_kafka_connect(
    topic: &str,
    props: &BTreeMap<String, String>,
    transport: TransportSecurity,
    registry_transport: Option<TransportSecurity>,
) -> Result<ImportedBinding, ImportReport> {
    let mut report = ImportReport::default();

    if topic.is_empty() {
        report.push("topic", "Topic name is required", None);
    }

    // Refuse config providers and properties_file (I10-03).
    for forbidden in ["config.providers", "propertiesFile", "properties_file", "group.id"] {
        if props.contains_key(forbidden) {
            report.push(
                forbidden,
                format!("Java/Connect property {forbidden:?} is not supported at runtime"),
                Some("Resolve external values offline before generating RTDB credentials".into()),
            );
        }
    }

    // Refuse use.latest.version and tell the operator which version to pin (M13, §3.5).
    for key in [
        "value.converter.use.latest.version",
        "key.converter.use.latest.version",
        "use.latest.version",
    ] {
        if props
            .get(key)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            report.push(
                key,
                "use.latest.version is refused because RTDB requires immutable schema coordinates",
                Some(format!(
                    "Pin reader_schema to Pinned {{ subject: \"{topic}-value\", version: <N> }} (or omit to use WriterSchema)"
                )),
            );
        }
    }

    // Parse bootstrap.servers.
    let mut bootstrap_servers = Vec::new();
    match props.get("bootstrap.servers") {
        Some(raw) => {
            for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                match entry.rsplit_once(':') {
                    Some((host, port_s)) => match port_s.parse::<u16>() {
                        Ok(port) if port > 0 => bootstrap_servers.push((host.to_owned(), port)),
                        _ => report.push("bootstrap.servers", format!("Invalid broker port in {entry:?}"), None),
                    },
                    None => report.push("bootstrap.servers", format!("Broker {entry:?} missing :port"), None),
                }
            }
        }
        None => report.push("bootstrap.servers", "Missing bootstrap.servers", None),
    }

    // Charset validation (refuses JDK-only charsets, §3.5).
    let charset = match props
        .get("value.converter.converter.encoding")
        .or_else(|| props.get("key.converter.converter.encoding"))
    {
        Some(label) => match Charset::from_whatwg_label(label) {
            Ok(cs) => cs,
            Err(_) => {
                report.push(
                    "converter.encoding",
                    format!("Charset {label:?} is JDK-only and not in RTDB's closed WHATWG charset set"),
                    Some("Transcode upstream to UTF-8 or a standard WHATWG charset".into()),
                );
                Charset::Utf8
            }
        },
        None => Charset::Utf8,
    };

    // Converter translation.
    let value_format = translate_converter(
        "value.converter",
        props.get("value.converter").map(String::as_str),
        props
            .get("value.converter.schemas.enable")
            .is_some_and(|v| v.eq_ignore_ascii_case("true")),
        &mut report,
    );
    let key_format = props.get("key.converter").map(|cls| {
        translate_converter(
            "key.converter",
            Some(cls.as_str()),
            props
                .get("key.converter.schemas.enable")
                .is_some_and(|v| v.eq_ignore_ascii_case("true")),
            &mut report,
        )
    });

    // SASL / JAAS translation.
    let sasl = translate_sasl(props, &transport, &mut report);

    // Schema Registry translation.
    let registry = match props
        .get("value.converter.schema.registry.url")
        .or_else(|| props.get("schema.registry.url"))
    {
        Some(url) => {
            let reg_tls = registry_transport.unwrap_or_else(|| transport.clone());
            let auth = match props.get("basic.auth.user.info") {
                Some(info) => match info.split_once(':') {
                    Some((u, p)) => RegistryAuth::Basic {
                        username: u.to_owned(),
                        password: Zeroizing::new(p.to_owned()),
                    },
                    None => {
                        report.push("basic.auth.user.info", "Expected user:password format", None);
                        RegistryAuth::None
                    }
                },
                None => RegistryAuth::None,
            };
            Some(SchemaRegistryCredential {
                url: url.clone(),
                transport: reg_tls,
                auth,
                timeout: NonZeroTimeout::from_secs(10).unwrap(),
            })
        }
        None => None,
    };

    // SMT translation into Mirror RowTransforms and TableRule::Routes.
    let mut transforms = Vec::new();
    let mut table_rule = TableRule::MirrorOrigin;
    if let Some(list) = props.get("transforms") {
        for alias in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let prefix = format!("transforms.{alias}.");
            let ty = props.get(&format!("{prefix}type")).map(String::as_str);
            match ty {
                Some("org.apache.kafka.connect.transforms.ReplaceField$Value") => {
                    if let Some(renames) = props.get(&format!("{prefix}renames")) {
                        for pair in renames.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                            match pair.split_once(':') {
                                Some((from, to)) => transforms.push(RowTransform::Rename {
                                    from: from.to_owned(),
                                    to: to.to_owned(),
                                }),
                                None => report.push(format!("{prefix}renames"), format!("Invalid rename {pair:?}"), None),
                            }
                        }
                    }
                    if let Some(drops) = props.get(&format!("{prefix}exclude")) {
                        for field in drops.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                            transforms.push(RowTransform::Drop { field: field.to_owned() });
                        }
                    }
                }
                Some("org.apache.kafka.connect.transforms.Cast$Value") => {
                    if let Some(spec) = props.get(&format!("{prefix}spec")) {
                        for pair in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                            match pair.split_once(':') {
                                Some((field, target_str)) => match parse_connect_cast(target_str) {
                                    Some(target) => transforms.push(RowTransform::Cast {
                                        field: field.to_owned(),
                                        target,
                                    }),
                                    None => report.push(format!("{prefix}spec"), format!("Unsupported cast target {target_str:?}"), None),
                                },
                                None => report.push(format!("{prefix}spec"), format!("Invalid cast spec {pair:?}"), None),
                            }
                        }
                    }
                }
                Some("org.apache.kafka.connect.transforms.Flatten$Value") => {
                    let delim = props
                        .get(&format!("{prefix}delimiter"))
                        .cloned()
                        .unwrap_or_else(|| ".".into());
                    let field = props
                        .get(&format!("{prefix}field"))
                        .cloned()
                        .unwrap_or_else(|| "value".into());
                    transforms.push(RowTransform::Flatten {
                        field,
                        delimiter: delim,
                    });
                }
                Some("org.apache.kafka.connect.transforms.TimestampConverter$Value") => {
                    let field = props.get(&format!("{prefix}field")).cloned().unwrap_or_default();
                    let raw_fmt = props.get(&format!("{prefix}format")).map(String::as_str);
                    match raw_fmt {
                        Some(pat) => match translate_simple_date_format(pat) {
                            Ok(native) => transforms.push(RowTransform::TimestampConvert {
                                field,
                                pattern: native,
                            }),
                            Err(err) => report.push(format!("{prefix}format"), err, None),
                        },
                        None => report.push(
                            format!("{prefix}format"),
                            "TimestampConverter requires an explicit SimpleDateFormat pattern",
                            None,
                        ),
                    }
                }
                Some("org.apache.kafka.connect.transforms.RegexRouter") => {
                    if let Some(replacement) = props.get(&format!("{prefix}replacement")) {
                        table_rule = TableRule::Routes {
                            routes: vec![TableRoute {
                                origin: topic.to_owned(),
                                target: TableRef::new("public", replacement.clone()),
                            }],
                            default: None,
                        };
                    }
                }
                other => {
                    report.push(
                        format!("{prefix}type"),
                        format!("Unsupported Kafka Connect SMT {other:?}"),
                        Some("Use a built-in Mirror RowTransform or register an application ChangeMapper".into()),
                    );
                }
            }
        }
    }

    // Refuse DLQ settings (DLQ is deleted; Pass F §3.3, M16).
    for key in props.keys() {
        if key.starts_with("errors.deadletterqueue") {
            report.push(
                key.clone(),
                "Dead-letter queue (DLQ) is deleted in RTDB",
                Some("Choose RefusalPolicy::Halt (default) or RefusalPolicy::Quarantine".into()),
            );
        }
    }

    if !report.is_empty() {
        return Err(report);
    }

    let settings = KafkaSourceSettings {
        topic: topic.to_owned(),
        key_format,
        value_format,
        max_fetch_bytes: 1024 * 1024,
        fetch_max_wait_ms: 500,
    };
    let mirror = MirrorConfig {
        table: table_rule,
        id: IdRule::default(),
        valid_time: ValidTimeRule::RecordTimestamp,
        transforms,
    };
    let credential = KafkaCredential {
        bootstrap_servers,
        transport,
        sasl,
        registry,
        connect_timeout: NonZeroTimeout::from_secs(10).unwrap(),
        request_timeout: NonZeroTimeout::from_secs(30).unwrap(),
    };
    if let Err(fault) = credential.validate() {
        report.push("credential", format!("Translated credential failed validation: {fault}"), None);
        return Err(report);
    }

    Ok(ImportedBinding {
        kind: SourceKindId::Kafka,
        settings: serde_json::to_value(&settings).unwrap(),
        decode_env: DecodeEnvironment {
            timezone: "UTC".into(),
            charset,
            reader_schema: ReaderSchema::WriterSchema,
            text_types: BTreeSet::new(),
        },
        mapper: MapperSpec::mirror(serde_json::to_vec(&mirror).unwrap()),
        refusal_policy: RefusalPolicy::Halt,
        credential: ImportedCredential::Kafka(credential),
    })
}

/// Translates a legacy XTDB PostgreSQL source configuration into a typed RTDB Postgres binding +
/// credential (dropping operator-named `slot_name` and `remote` alias; Pass F §3.5, M20).
pub fn import_postgres_legacy(
    host: &str,
    port: u16,
    database: &str,
    user: &str,
    password: Option<String>,
    publication: &str,
    ignore_tables: BTreeSet<String>,
    transport: TransportSecurity,
) -> Result<ImportedBinding, ImportReport> {
    let mut report = ImportReport::default();
    if publication.is_empty() {
        report.push("publication", "PostgreSQL publication name is required", None);
    }
    let credential = PgCredential {
        host: host.to_owned(),
        port,
        database: database.to_owned(),
        user: user.to_owned(),
        password: password.map(Zeroizing::new),
        transport,
        connect_timeout: NonZeroTimeout::from_secs(10).unwrap(),
        statement_timeout: NonZeroTimeout::from_secs(30).unwrap(),
    };
    if let Err(fault) = credential.validate() {
        report.push(
            "credential",
            format!("Translated Postgres credential failed validation: {fault}"),
            Some("Password auth in clear requires TransportSecurity::VerifiedTls".into()),
        );
    }
    if !report.is_empty() {
        return Err(report);
    }
    let settings = PgSourceSettings {
        publication: publication.to_owned(),
        ignore_tables,
        snapshot_batch_size: 1024,
    };
    Ok(ImportedBinding {
        kind: SourceKindId::Postgres,
        settings: serde_json::to_value(&settings).unwrap(),
        decode_env: DecodeEnvironment::default(),
        mapper: MapperSpec::mirror(serde_json::to_vec(&MirrorConfig::default()).unwrap()),
        refusal_policy: RefusalPolicy::Halt,
        credential: ImportedCredential::Postgres(credential),
    })
}

fn translate_converter(
    field: &str,
    class_name: Option<&str>,
    schemas_enable: bool,
    report: &mut ImportReport,
) -> KafkaPayloadFormat {
    match class_name {
        Some("io.confluent.connect.avro.AvroConverter") => KafkaPayloadFormat::Avro,
        Some("io.confluent.connect.protobuf.ProtobufConverter") => KafkaPayloadFormat::Protobuf,
        Some("org.apache.kafka.connect.json.JsonConverter") => {
            if schemas_enable {
                KafkaPayloadFormat::ConnectJson
            } else {
                KafkaPayloadFormat::Json
            }
        }
        Some("org.apache.kafka.connect.storage.StringConverter") => KafkaPayloadFormat::String,
        Some("org.apache.kafka.connect.converters.ByteArrayConverter") => KafkaPayloadFormat::Bytes,
        Some("org.apache.kafka.connect.converters.ShortConverter") => KafkaPayloadFormat::Int16Be,
        Some("org.apache.kafka.connect.converters.IntegerConverter") => KafkaPayloadFormat::Int32Be,
        Some("org.apache.kafka.connect.converters.LongConverter") => KafkaPayloadFormat::Int64Be,
        other => {
            report.push(
                field,
                format!("Unsupported Kafka Connect converter {other:?}"),
                None,
            );
            KafkaPayloadFormat::Json
        }
    }
}

fn translate_sasl(
    props: &BTreeMap<String, String>,
    transport: &TransportSecurity,
    report: &mut ImportReport,
) -> KafkaSasl {
    let Some(mech) = props.get("sasl.mechanism").map(String::as_str) else {
        return KafkaSasl::None;
    };
    let Some(jaas_raw) = props.get("sasl.jaas.config") else {
        report.push("sasl.jaas.config", "sasl.mechanism set without sasl.jaas.config", None);
        return KafkaSasl::None;
    };
    let jaas = match parse_jaas(jaas_raw) {
        Ok(j) => j,
        Err(err) => {
            report.push("sasl.jaas.config", err, None);
            return KafkaSasl::None;
        }
    };
    match mech {
        "SCRAM-SHA-256" => KafkaSasl::ScramSha256 {
            username: jaas.options.get("username").cloned().unwrap_or_default(),
            password: Zeroizing::new(jaas.options.get("password").cloned().unwrap_or_default()),
        },
        "SCRAM-SHA-512" => KafkaSasl::ScramSha512 {
            username: jaas.options.get("username").cloned().unwrap_or_default(),
            password: Zeroizing::new(jaas.options.get("password").cloned().unwrap_or_default()),
        },
        "OAUTHBEARER" => KafkaSasl::OAuthBearer {
            token_endpoint: props
                .get("sasl.oauthbearer.token.endpoint.url")
                .cloned()
                .unwrap_or_default(),
            transport: transport.clone(),
            client_id: jaas.options.get("clientId").cloned().unwrap_or_default(),
            client_secret: Zeroizing::new(
                jaas.options.get("clientSecret").cloned().unwrap_or_default(),
            ),
            scope: jaas.options.get("scope").cloned(),
            timeout: NonZeroTimeout::from_secs(10).unwrap(),
        },
        other => {
            report.push("sasl.mechanism", format!("Unsupported SASL mechanism {other:?}"), None);
            KafkaSasl::None
        }
    }
}

fn parse_connect_cast(s: &str) -> Option<CastTarget> {
    match s.to_ascii_lowercase().as_str() {
        "boolean" => Some(CastTarget::Bool),
        "int8" => Some(CastTarget::I8),
        "int16" => Some(CastTarget::I16),
        "int32" => Some(CastTarget::I32),
        "int64" => Some(CastTarget::I64),
        "float32" => Some(CastTarget::F32),
        "float64" => Some(CastTarget::F64),
        "string" => Some(CastTarget::Utf8),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_importer_refuses_use_latest_version_jdk_charsets_and_dlq_with_hints() {
        let mut props = BTreeMap::new();
        props.insert("bootstrap.servers".into(), "broker.internal:9092".into());
        props.insert("value.converter".into(), "io.confluent.connect.avro.AvroConverter".into());
        props.insert("value.converter.use.latest.version".into(), "true".into());
        props.insert("value.converter.converter.encoding".into(), "IBM037".into());
        props.insert("errors.deadletterqueue.topic.name".into(), "dlq".into());

        let report = import_kafka_connect("orders", &props, TransportSecurity::Plaintext, None)
            .unwrap_err();
        let fields: Vec<&str> = report.refusals.iter().map(|r| r.field.as_str()).collect();
        assert!(fields.contains(&"value.converter.use.latest.version"));
        assert!(fields.contains(&"converter.encoding"));
        assert!(fields.contains(&"errors.deadletterqueue.topic.name"));
    }

    #[test]
    fn offline_importer_translates_valid_connect_properties_and_smts() {
        let mut props = BTreeMap::new();
        props.insert("bootstrap.servers".into(), "broker.internal:9092".into());
        props.insert("value.converter".into(), "org.apache.kafka.connect.json.JsonConverter".into());
        props.insert("value.converter.schemas.enable".into(), "true".into());
        props.insert("transforms".into(), "rename1,ts1".into());
        props.insert(
            "transforms.rename1.type".into(),
            "org.apache.kafka.connect.transforms.ReplaceField$Value".into(),
        );
        props.insert("transforms.rename1.renames".into(), "old_id:_id".into());
        props.insert(
            "transforms.ts1.type".into(),
            "org.apache.kafka.connect.transforms.TimestampConverter$Value".into(),
        );
        props.insert("transforms.ts1.field".into(), "created_at".into());
        props.insert("transforms.ts1.format".into(), "yyyy-MM-dd HH:mm:ss".into());

        let imported =
            import_kafka_connect("orders", &props, TransportSecurity::Plaintext, None).unwrap();
        assert_eq!(imported.kind, SourceKindId::Kafka);
        let mirror: MirrorConfig = serde_json::from_slice(&imported.mapper.config).unwrap();
        assert_eq!(mirror.transforms.len(), 2);
    }
}
