//! A coordinator routes slices. A stateless reader redeems them within its isolated budget.
//! The host may inherit the node's execution budget. Flight receives a resolved byte count.

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnalyticalSettings<Memory = usize> {
    ReadWrite { parallel_slices: u32, endpoints: Vec<String> },
    StatelessReader { analytical_memory_bytes: Memory },
}

impl<Memory> Default for AnalyticalSettings<Memory> {
    fn default() -> Self { Self::ReadWrite { parallel_slices: 1, endpoints: Vec::new() } }
}

impl<Memory> AnalyticalSettings<Memory> {
    pub fn is_stateless_reader(&self) -> bool { matches!(self, Self::StatelessReader { .. }) }

    pub fn endpoints(&self) -> &[String] {
        match self {
            Self::ReadWrite { endpoints, .. } => endpoints,
            Self::StatelessReader { .. } => &[],
        }
    }

    pub fn parallel_slices(&self) -> u32 {
        match self {
            Self::ReadWrite { parallel_slices, .. } => *parallel_slices,
            Self::StatelessReader { .. } => 1,
        }
    }
}
