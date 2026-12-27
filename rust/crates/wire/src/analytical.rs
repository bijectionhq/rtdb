//! A coordinator routes slices. A stateless reader redeems them within its isolated budget.
//! The host may inherit the node's execution budget. Flight receives a resolved byte count.

#[path = "analytical_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod analytical_w46_step;

use analytical_w46_step::{Routing, SINGLE_SLICE};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnalyticalSettings<Memory = usize> {
    ReadWrite { parallel_slices: u32, endpoints: Vec<String> },
    StatelessReader { analytical_memory_bytes: Memory },
}

impl<Memory> Default for AnalyticalSettings<Memory> {
    fn default() -> Self { Self::ReadWrite { parallel_slices: SINGLE_SLICE, endpoints: Vec::new() } }
}

impl<Memory> AnalyticalSettings<Memory> {
    fn routing(&self) -> Routing<&[String]> {
        let coordinator = match self {
            Self::ReadWrite { parallel_slices, endpoints } => Some((*parallel_slices, endpoints.as_slice())),
            Self::StatelessReader { .. } => None,
        };
        analytical_w46_step::resolve(coordinator, &[])
    }

    pub fn is_stateless_reader(&self) -> bool { self.routing().stateless }

    pub fn endpoints(&self) -> &[String] { self.routing().endpoints }

    pub fn parallel_slices(&self) -> u32 { self.routing().parallel_slices }
}

#[cfg(test)]
mod tests {
    use super::AnalyticalSettings;

    #[test]
    fn a_local_coordinator_and_a_reader_differ_even_with_the_same_fan_out() {
        let local = AnalyticalSettings::<usize>::default();
        let reader = AnalyticalSettings::StatelessReader { analytical_memory_bytes: 4096usize };
        assert!(!local.is_stateless_reader());
        assert!(reader.is_stateless_reader());
        assert!(local.endpoints().is_empty());
        assert!(reader.endpoints().is_empty());
        assert_eq!(local.parallel_slices(), 1);
        assert_eq!(reader.parallel_slices(), 1);
    }

    #[test]
    fn a_coordinator_exposes_its_exact_slice_count_and_endpoint_order() {
        let settings = AnalyticalSettings::<usize>::ReadWrite {
            parallel_slices: 0, endpoints: vec!["west".into(), "east".into()],
        };
        assert!(!settings.is_stateless_reader());
        assert_eq!(settings.parallel_slices(), 0);
        assert_eq!(settings.endpoints(), ["west", "east"]);
    }
}
