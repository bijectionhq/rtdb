use std::fmt;

use rtdb_value::error::Anomaly;

/// Transit inputs that have no native RTDB value representation and are refused at decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransitRefusal {
    /// Clojure form (`xt/clj-form`, `xtdb/clj-form`) or Clojure symbol (`~$...`).
    ClojureForm,
    /// JVM throwable or error payload (`xt/error`, `xtdb/illegal-arg`, `xtdb/runtime-err`, `xtdb/exception-info`).
    Throwable,
    /// Transit link (`link`).
    Link,
    /// XTDB transaction key (`xtdb/tx-key`).
    TxKey,
    /// Host filesystem path (`xt/path`).
    Path,
    /// XTDB key-casing function (`xtdb/key-fn`).
    KeyFn,
    /// Any other unrecognized Transit tag.
    UnknownTag(String),
    /// A Transit map whose key is neither a string nor a keyword.
    UnsupportedMapKey,
    /// Malformed Transit wire framing, JSON/MessagePack syntax, or invalid representation for a known tag.
    Malformed(String),
}

impl TransitRefusal {
    pub fn into_anomaly(self) -> Anomaly {
        let message = self.to_string();
        match self {
            Self::ClojureForm => Anomaly::from_code(crate::transit::errors::CLOJURE_FORM, message),
            Self::Throwable => Anomaly::from_code(crate::transit::errors::THROWABLE, message),
            Self::Link => Anomaly::from_code(crate::transit::errors::LINK, message),
            Self::TxKey => Anomaly::from_code(crate::transit::errors::TX_KEY, message),
            Self::Path => Anomaly::from_code(crate::transit::errors::PATH, message),
            Self::KeyFn => Anomaly::from_code(crate::transit::errors::KEY_FN, message),
            Self::UnknownTag(_) => Anomaly::from_code(crate::transit::errors::UNKNOWN_TAG, message),
            Self::UnsupportedMapKey => Anomaly::from_code(crate::transit::errors::UNSUPPORTED_MAP_KEY, message),
            Self::Malformed(_) => Anomaly::from_code(crate::transit::errors::INVALID_TRANSIT, message),
        }
    }
}

impl fmt::Display for TransitRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClojureForm => f.write_str("Transit Clojure forms and symbols are not supported"),
            Self::Throwable => f.write_str("Transit throwable values are not supported"),
            Self::Link => f.write_str("Transit link values are not supported"),
            Self::TxKey => f.write_str("Transit transaction key values are not supported"),
            Self::Path => f.write_str("Transit host path values are not supported"),
            Self::KeyFn => f.write_str("Transit key-fn values are not supported"),
            Self::UnknownTag(tag) => write!(f, "Transit tag '{tag}' is not supported"),
            Self::UnsupportedMapKey => f.write_str("Transit document maps require string or keyword keys"),
            Self::Malformed(detail) => f.write_str(detail),
        }
    }
}

impl std::error::Error for TransitRefusal {}

impl From<Anomaly> for TransitRefusal {
    fn from(error: Anomaly) -> Self {
        Self::Malformed(error.message.unwrap_or_else(|| error.code.name.to_owned()))
    }
}
