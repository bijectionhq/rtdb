//! Single Arrow extension-name table for RTDB values (Pass H D31).
//!
//! Only values without a native or canonical Arrow representation carry an RTDB extension name;
//! UUID uses Arrow's canonical `arrow.uuid`. Legacy `xt/*` and bare `uuid`/`uri`/`set` names are
//! unknown and refuse on input.

/// Standard Arrow schema metadata key for an extension type name.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Standard Arrow schema metadata key for extension type metadata.
pub const EXTENSION_METADATA_KEY: &str = "ARROW:extension:metadata";

#[path = "extension/extension_type.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod extension_type;

#[path = "extension_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod extension_w43_step;

pub use extension_type::ExtensionType;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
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
}

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
impl ExtensionType {
    pub closed spec fn spelling(self) -> Seq<char> { extension_w43_step::canonical(self) }
    pub closed spec fn parse_name(name: Seq<char>) -> Option<Self> { extension_w43_step::recognized(name) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExtensionType {
    /// The sole spelling of each Arrow extension type name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.spelling()))]
    pub const fn name(self) -> &'static str {
        extension_w43_step::spelling(self)
    }

    /// Parses an RTDB or canonical Arrow extension name; legacy `xt/*` and bare names return `None`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::parse_name(name@)))]
    pub fn from_name(name: &str) -> Option<Self> {
        extension_w43_step::parse(name)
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
