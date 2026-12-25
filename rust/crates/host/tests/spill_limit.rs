use rtdb_host::config::NodeConfiguration;

fn spill_limit(yaml: &str, ingest: bool) -> rtdb_value::error::Result<u64> {
    Ok(NodeConfiguration::from_yaml_with_environment(yaml, &|_: &str| None, ingest, std::time::UNIX_EPOCH)?.node_options(1 << 20)?.query.spill_limit_bytes)
}

#[test]
fn the_spill_limit_reaches_the_query_options_and_is_unlimited_unless_stated() {
    for ingest in [false, true] {
        for yaml in ["", "query: {}"] {
            assert_eq!(spill_limit(yaml, ingest).unwrap(), rtdb_query::QueryOptions::UNLIMITED_SPILL, "{yaml:?}");
        }
        for (text, expected) in [("0", 0), ("4096", 4096), ("18446744073709551615", u64::MAX)] {
            assert_eq!(spill_limit(&format!("query: {{spillLimitBytes: {text}}}"), ingest).unwrap(), expected);
        }
    }
}

#[test]
fn a_spill_limit_that_is_no_byte_count_is_refused() {
    for yaml in ["query: {spillLimitBytes: -1}", "query: {spillLimitBytes: 1GiB}", "query: {spillLimitBytes: 1.5}"] {
        assert_eq!(spill_limit(yaml, false).unwrap_err().code.name, "rtdb.host/invalid-node-config", "{yaml}");
    }
    for yaml in ["query: {spillLimit: 4096}", "query: 4096"] {
        assert!(spill_limit(yaml, false).is_err(), "{yaml}");
    }
}
