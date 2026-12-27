//! How far a purge can say that a destroyed key is forgotten.

use serde::{Deserialize, Serialize};

/// The custody class that a purge receipt states for the keys whose destruction it rests on.
///
/// It is a promise to the holder of a receipt, not a description of a medium. A deployment provider maps what it read of
/// its own storage onto one of these classes, and a new provider that keeps the promise needs no new class.
/// It is stated of the custody as it was opened. It says nothing about storage whose settings are changed later.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum ErasureAssurance {
    /// The keys lie in independent failure domains, and their custody showed at open that no destroyed key leaves a
    /// readable copy.
    DistributedAttested,
    /// The keys lie on one host. Nothing shows that a destroyed key left no readable copy.
    Local,
}
