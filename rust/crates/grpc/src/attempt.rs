//! The error of one attempt at a read that may run again.

use rtdb_value::error::Anomaly;
use tonic::Status;

/// Why an attempt at a read failed. A typed error decides whether another attempt follows, so it is not encoded before that is
/// decided. A status is the final answer of the protocol, and no attempt follows it.
#[derive(Debug)]
pub enum AttemptError {
    Anomaly(Anomaly),
    Status(Status),
}

impl AttemptError {
    /// `outcome` for the caller that decides on the next attempt: its error is typed, and an attempt that the protocol refused
    /// has ended.
    pub fn judged<T>(outcome: Result<T, Self>) -> Result<Result<T, Status>, Anomaly> {
        match outcome {
            Ok(answer) => Ok(Ok(answer)),
            Err(Self::Status(refused)) => Ok(Err(refused)),
            Err(Self::Anomaly(error)) => Err(error),
        }
    }
}

impl From<Anomaly> for AttemptError {
    fn from(error: Anomaly) -> Self { Self::Anomaly(error) }
}

impl From<Status> for AttemptError {
    fn from(status: Status) -> Self { Self::Status(status) }
}

impl From<AttemptError> for Status {
    fn from(error: AttemptError) -> Self {
        match error {
            AttemptError::Anomaly(error) => rtdb_wire::grpc::anomaly(error),
            AttemptError::Status(status) => status,
        }
    }
}
