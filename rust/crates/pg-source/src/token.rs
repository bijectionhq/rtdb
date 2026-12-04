use std::fmt;
use rtdb_types::{Anomaly, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lsn(pub u64);
impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xffff_ffff) }
}
impl std::str::FromStr for Lsn {
    type Err = Anomaly;
    fn from_str(text: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("xtdb.postgres/invalid-lsn", "LSN must contain two hexadecimal 32-bit words separated by a slash");
        let (high, low) = text.split_once('/').ok_or_else(invalid)?;
        let high = u32::from_str_radix(high, 16).map_err(|_| invalid())?;
        let low = u32::from_str_radix(low, 16).map_err(|_| invalid())?;
        Ok(Self((u64::from(high) << 32) | u64::from(low)))
    }
}

pub(crate) struct UpstreamAcknowledgement(Lsn);

impl UpstreamAcknowledgement {
    pub(crate) fn through(&self) -> Lsn { self.0 }
}

#[derive(Clone, Debug)]
pub struct ConfirmationState { held: Lsn, received: Lsn, durable: Option<Lsn>, replayable: Option<Lsn>, confirmed: Lsn }
impl ConfirmationState {
    pub fn new(resume: Lsn, durable: Option<Lsn>) -> Self { Self { held: resume, received: resume, durable, replayable: None, confirmed: Lsn(0) } }
    pub fn held(&self) -> Lsn { self.held }
    pub fn received(&self) -> Lsn { self.received }
    pub fn confirmed(&self) -> Lsn { self.confirmed }
    pub fn received_through(&mut self, lsn: Lsn) { self.received = self.received.max(lsn); }
    pub fn submitted(&mut self, lsn: Lsn) { self.held = self.held.max(lsn); }
    pub fn adopted(&mut self, lsn: Option<Lsn>) { self.durable = self.durable.max(lsn); }
    pub fn recovered_by_replay(&mut self, lsn: Lsn) {
        if lsn <= self.held { self.replayable = self.replayable.max(Some(lsn)); }
    }
    pub fn confirmable(&self) -> Lsn {
        self.durable.max(self.replayable).unwrap_or_default().min(self.held)
    }
    pub(crate) fn acknowledgement(&self) -> UpstreamAcknowledgement {
        UpstreamAcknowledgement(self.confirmable().max(self.confirmed))
    }

    pub fn confirmed_through(&mut self, lsn: Lsn) {
        self.confirmed = self.confirmed.max(lsn.min(self.confirmable()));
    }
}
