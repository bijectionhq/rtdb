//! The scope and projections of a runtime-owned catalog section.

use rtdb_value::error::Anomaly;

pub fn required_extension() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "The catalog requires an installed extension")
}

pub fn retired_layout() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "The checkpoint uses a retired placed catalog layout")
}

pub fn missing_admission() -> Anomaly {
    Anomaly::from_code(rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, "Placed catalog references require placed schema admission")
}
