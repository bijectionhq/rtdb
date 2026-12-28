use std::sync::Arc;

use rtdb_query::{QueryAdmission, QueryCpu};
use rtdb_value::error::Result;

/// One admitted protocol execution, retaining the catalog pins and transaction claim collector through binding.
pub struct StatementAdmission {
    pub(crate) read: QueryAdmission,
    pub(crate) claims: Option<Arc<rtdb_domain::claim::reads::ClaimReads>>,
}

impl StatementAdmission {
    pub(crate) fn over(read: QueryAdmission) -> Self {
        Self { read, claims: None }
    }
}

/// The CPU allowance shared by statements on an enrolled read replica.
#[derive(Clone)]
pub struct ReadCpuAllowance(pub(crate) Arc<QueryCpu>);

impl ReadCpuAllowance {
    pub fn limited(
        millis_per_second: u64,
        cpu: Arc<dyn rtdb_effects::CpuMeter>,
        monotonic: Arc<dyn bijection_effects::Monotonic>,
    ) -> Result<Self> {
        QueryCpu::limited(millis_per_second, cpu, monotonic).map(Self)
    }
}
