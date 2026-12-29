pub(super) fn run<F: std::future::Future>(test: F) -> F::Output {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap().block_on(test)
}
