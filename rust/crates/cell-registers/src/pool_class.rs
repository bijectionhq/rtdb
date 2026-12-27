//! The placement class stored in a pool registration.

use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PoolClass(String);

impl PoolClass {
    pub fn parse(class: &str) -> Result<Self> { Self::try_from(class.to_owned()) }

    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for PoolClass {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(class: String) -> Result<Self> {
        rtdb_register_schema::register::check_component(&class)?;
        if !crate::records::bounds_step::pool_class_fits(class.len()) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CONFIGURATION, "A pool class is at most 64 bytes"));
        }
        Ok(Self(class))
    }
}

impl From<PoolClass> for String {
    fn from(class: PoolClass) -> Self { class.0 }
}
