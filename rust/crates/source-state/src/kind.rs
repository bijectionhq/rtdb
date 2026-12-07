use std::fmt;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// Closed set of upstream protocols RTDB ingests (Pass F M23).
/// An application-defined source kind is unrepresentable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKindId {
    Postgres,
    Kafka,
}

impl SourceKindId {
    pub const ALL: [Self; 2] = [Self::Postgres, Self::Kafka];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Kafka => "kafka",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "postgres" => Ok(Self::Postgres),
            "kafka" => Ok(Self::Kafka),
            other => Err(Anomaly::incorrect(
                "rtdb/source-kind",
                format!("Unknown source kind {other:?}"),
            )),
        }
    }

    /// Whether bindings of this kind hold a folded upstream lease (Postgres slot: yes; Kafka: no).
    pub const fn has_lease(self) -> bool {
        match self {
            Self::Postgres => true,
            Self::Kafka => false,
        }
    }
}

impl fmt::Display for SourceKindId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_kind_id_round_trips_and_refuses_unknown_kinds() {
        for kind in SourceKindId::ALL {
            assert_eq!(SourceKindId::parse(kind.as_str()).unwrap(), kind);
        }
        assert!(SourceKindId::Postgres.has_lease());
        assert!(!SourceKindId::Kafka.has_lease());
        assert_eq!(
            SourceKindId::parse("xtdb.postgres.proto.PostgresSourceConfig")
                .unwrap_err()
                .code,
            "rtdb/source-kind"
        );
    }
}
