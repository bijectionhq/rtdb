//! Single Arrow extension-name table for RTDB values (Pass H D31).
//!
//! Only values without a native or canonical Arrow representation carry an RTDB extension name;
//! UUID uses Arrow's canonical `arrow.uuid`. Legacy `xt/*` and bare `uuid`/`uri`/`set` names are
//! unknown and refuse on input.

/// Standard Arrow schema metadata key for an extension type name.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Standard Arrow schema metadata key for extension type metadata.
pub const EXTENSION_METADATA_KEY: &str = "ARROW:extension:metadata";

/// The closed set of Arrow extension types admitted by RTDB.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExtensionType {
    Uuid,
    Keyword,
    Uri,
    Oid,
    RegClass,
    RegProc,
    Set,
    TimestampTzRange,
    Interval,
}

impl ExtensionType {
    pub const ALL: &'static [Self] = &[
        Self::Uuid,
        Self::Keyword,
        Self::Uri,
        Self::Oid,
        Self::RegClass,
        Self::RegProc,
        Self::Set,
        Self::TimestampTzRange,
        Self::Interval,
    ];

    /// The sole spelling of each Arrow extension type name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Uuid => "arrow.uuid",
            Self::Keyword => "rtdb.keyword",
            Self::Uri => "rtdb.uri",
            Self::Oid => "rtdb.oid",
            Self::RegClass => "rtdb.regclass",
            Self::RegProc => "rtdb.regproc",
            Self::Set => "rtdb.set",
            Self::TimestampTzRange => "rtdb.tstz-range",
            Self::Interval => "rtdb.interval",
        }
    }

    /// Parses an RTDB or canonical Arrow extension name; legacy `xt/*` and bare names return `None`.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "arrow.uuid" => Some(Self::Uuid),
            "rtdb.keyword" => Some(Self::Keyword),
            "rtdb.uri" => Some(Self::Uri),
            "rtdb.oid" => Some(Self::Oid),
            "rtdb.regclass" => Some(Self::RegClass),
            "rtdb.regproc" => Some(Self::RegProc),
            "rtdb.set" => Some(Self::Set),
            "rtdb.tstz-range" => Some(Self::TimestampTzRange),
            "rtdb.interval" => Some(Self::Interval),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ExtensionType;

    #[test]
    fn extension_type_round_trips_every_variant_and_refuses_legacy_names() {
        for variant in ExtensionType::ALL {
            assert_eq!(ExtensionType::from_name(variant.name()), Some(*variant));
        }
        assert_eq!(ExtensionType::Uuid.name(), "arrow.uuid");
        assert_eq!(ExtensionType::Keyword.name(), "rtdb.keyword");
        assert_eq!(ExtensionType::Uri.name(), "rtdb.uri");
        assert_eq!(ExtensionType::Oid.name(), "rtdb.oid");
        assert_eq!(ExtensionType::RegClass.name(), "rtdb.regclass");
        assert_eq!(ExtensionType::RegProc.name(), "rtdb.regproc");
        assert_eq!(ExtensionType::Set.name(), "rtdb.set");
        assert_eq!(ExtensionType::TimestampTzRange.name(), "rtdb.tstz-range");
        assert_eq!(ExtensionType::Interval.name(), "rtdb.interval");

        for legacy in [
            "uuid",
            "uri",
            "set",
            "xt/uuid",
            "xt/keyword",
            "xt/clj-keyword",
            "xt/uri",
            "xt/oid",
            "xt/regclass",
            "xt/regproc",
            "xt/set",
            "xt/interval",
            "xt/intervalDMMType",
            "xt/interval-month-day-micro",
            "xt/tstz-range",
            "xt/transit+msgpack",
        ] {
            assert_eq!(ExtensionType::from_name(legacy), None, "{legacy}");
        }
    }
}
