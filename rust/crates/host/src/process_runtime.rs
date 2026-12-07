/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;
