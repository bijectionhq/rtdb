/// Local time for pacing, transport cutoffs, and observation.
pub trait HostClock: Send + Sync {
    fn runtime_now(&self) -> std::time::Instant;
    fn steady_now(&self) -> std::time::Instant;
    fn wall_now(&self) -> std::time::SystemTime;
}
