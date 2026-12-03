use rtdb_types::{Anomaly, Result};

/// The writer format this build writes, and the highest one it reads.
pub const FORMAT_VERSION: u32 = 2;

/// The lowest format this build reads: format 1 derived iids without a key, and nothing here reads it.
const MIN_READ_FORMAT_VERSION: u32 = 2;

/// The format of every log written before format floors existed, which a log without a floor is read at.
const FIRST_FORMAT_VERSION: u32 = 1;

pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

pub const FORMAT_BELOW_FLOOR: &str = "rtdb.fold/format-below-floor";

/// Whether this build writes above `floor`, the floor a log has raised so far, and so has to raise it first.
pub fn raises_format_floor(floor: u32) -> bool { FORMAT_VERSION > floor.max(FIRST_FORMAT_VERSION) }

/// Refuses a log or root whose format floor is above what this build reads, so the caller can redirect it to a newer
/// node, and one whose floor is below what any build reads, which no node can serve.
pub fn require_format(floor: u32) -> Result<()> {
    let format = floor.max(FIRST_FORMAT_VERSION);
    if format < MIN_READ_FORMAT_VERSION {
        return Err(Anomaly::unsupported(FORMAT_BELOW_FLOOR,
            format!("The log was written at format {format}, below this node's lowest readable {MIN_READ_FORMAT_VERSION}"))
            .with_context("format-floor", floor.into())
            .with_context("lowest-readable-format", MIN_READ_FORMAT_VERSION.into()));
    }
    if format <= FORMAT_VERSION { return Ok(()); }
    Err(Anomaly::unsupported(FORMAT_UNSUPPORTED, format!("The log needs writer format {floor}, above this node's {FORMAT_VERSION}"))
        .with_context("format-floor", floor.into())
        .with_context("supported-format", FORMAT_VERSION.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_floor_above_the_supported_format_is_refused_as_unsupported() {
        require_format(FORMAT_VERSION).unwrap();
        let refused = require_format(FORMAT_VERSION + 1).unwrap_err();
        assert_eq!(refused.code, FORMAT_UNSUPPORTED);
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Unsupported);
    }

    #[test]
    fn a_floor_one_store_is_refused_below_the_floor() {
        let refused = require_format(1).unwrap_err();
        assert_eq!(refused.code, FORMAT_BELOW_FLOOR);
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Unsupported);
    }

    #[test]
    fn a_store_without_a_floor_is_refused_below_the_floor() {
        assert_eq!(require_format(0).unwrap_err().code, FORMAT_BELOW_FLOOR);
    }

    #[test]
    fn a_log_without_a_floor_has_to_raise_it_before_writing() {
        assert!(raises_format_floor(0));
        assert!(raises_format_floor(1));
        assert!(!raises_format_floor(FORMAT_VERSION));
    }
}
