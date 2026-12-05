use serde::{Deserialize, Serialize};
use rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum At {
    #[default]
    Latest,
    AtLeast(Basis),
    Exactly(Basis),
    Linearizable,
    AsOf(Timestamp),
}
