use rtdb_types::{Anomaly, Result};

/// The writer format this build writes, and the highest one it reads.
pub const FORMAT_VERSION: u32 = 1;

/// The format of every log written before format floors existed, which a log without a floor is read at.
const FIRST_FORMAT_VERSION: u32 = 1;

pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

/// Whether this build writes above `floor`, the floor a log has raised so far, and so has to raise it first.
pub fn raises_format_floor(floor: u32) -> bool { FORMAT_VERSION > floor.max(FIRST_FORMAT_VERSION) }

/// Refuses a log or root whose format floor is above what this build reads, so the caller can redirect it to a newer
/// node.
pub fn require_format(floor: u32) -> Result<()> {
    if floor <= FORMAT_VERSION { return Ok(()); }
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
        require_format(0).unwrap();
        let refused = require_format(FORMAT_VERSION + 1).unwrap_err();
        assert_eq!(refused.code, FORMAT_UNSUPPORTED);
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Unsupported);
    }

    #[test]
    fn a_log_without_a_floor_is_at_the_first_format() {
        assert!(!raises_format_floor(0), "the first format needs no floor");
        assert!(!raises_format_floor(FORMAT_VERSION));
    }
}
