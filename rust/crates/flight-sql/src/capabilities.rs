//! Typed `rtdb.session.v1.Capabilities` advertised by Flight SQL (Pass N §3.3, I09-12, I09-15).

use rtdb_wire::session::v1::{Capabilities, Feature, ServiceLimits};

use crate::FlightTransport;

/// Returns the typed `rtdb.session.v1.Capabilities` supported by this Flight SQL listener,
/// including supported [`crate::ingest::IngestMode`] features and configured limits.
pub fn flight_sql_capabilities(transport: &FlightTransport) -> Capabilities {
    Capabilities {
        features: vec![
            Feature::IngestAppendOnExists as i32,
            Feature::IngestCreateOnMissing as i32,
            Feature::ExactRead as i32,
            Feature::ChangesProgressOnly as i32,
            Feature::ChangesAppliedPositions as i32,
            Feature::RowDeadlines as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: 10_000,
            max_change_groups: 1_024,
            max_wait_millis: transport.session_idle_timeout.as_millis().min(u64::MAX as u128) as u64,
            min_key_bytes: 1,
            max_key_bytes: 4_096,
            max_row_deadlines: 1_024,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertises_supported_ingest_modes_and_typed_limits() {
        let caps = flight_sql_capabilities(&FlightTransport::default());
        assert!(caps.features.contains(&(Feature::IngestAppendOnExists as i32)));
        assert!(caps.features.contains(&(Feature::IngestCreateOnMissing as i32)));
        let limits = caps.limits.expect("service limits");
        assert!(limits.max_page_rows > 0);
        assert!(limits.max_key_bytes >= limits.min_key_bytes);
    }
}
