use rtdb_value::error::Anomaly;

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CATALOG, error.to_string())
}

pub mod entry;
