use rtdb_value::error::{Anomaly, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacedTerminal {
    pub commitment: [u8; 32],
    pub fenced: bool,
}

impl PlacedTerminal {
    pub fn decode(wire: &[u8]) -> Result<Self> {
        let (kind, commitment) = wire.split_first().ok_or_else(invalid)?;
        if *kind > 1 { return Err(invalid()); }
        Ok(Self { commitment: commitment.try_into().map_err(|_| invalid())?, fenced: *kind == 1 })
    }
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-placed-attempt", "Placed attempt needs a history, nonzero writer epoch and valid source position")
}
