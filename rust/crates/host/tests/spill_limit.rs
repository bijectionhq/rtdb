use rtdb_host::config::NodeConfiguration;

fn spill_limit(yaml: &str) -> rtdb_value::error::Result<u64> {
    Ok(NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(yaml)?, std::time::UNIX_EPOCH)?.node_options(1 << 20)?.query.spill_limit_bytes)
}

#[test]
fn the_spill_limit_reaches_the_query_options_and_is_unlimited_unless_stated() {
    for yaml in ["", "query: {}"] {
        assert_eq!(spill_limit(yaml).unwrap(), rtdb_query::QueryOptions::UNLIMITED_SPILL, "{yaml:?}");
    }
    for (text, expected) in [("0", 0), ("4096", 4096), ("18446744073709551615", u64::MAX)] {
        assert_eq!(spill_limit(&format!("query: {{spillLimitBytes: {text}}}")).unwrap(), expected);
    }
}

#[test]
fn a_spill_limit_that_is_no_byte_count_is_refused() {
    for yaml in ["query: {spillLimitBytes: -1}", "query: {spillLimitBytes: 1GiB}", "query: {spillLimitBytes: 1.5}"] {
        assert_eq!(spill_limit(yaml).unwrap_err().code.name, "rtdb.host/invalid-node-config", "{yaml}");
    }
    for yaml in ["query: {spillLimit: 4096}", "query: 4096"] {
        assert!(spill_limit(yaml).is_err(), "{yaml}");
    }
}
