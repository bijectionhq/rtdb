//! The immutable custody of a database at birth.
use serde::{Deserialize, Serialize};

/// Control fixes custody at creation. Descendants inherit it even if the audience,
/// statement, writer, region or placement changes. A request never supplies it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Custody {
    Standalone,
    Managed,
}
