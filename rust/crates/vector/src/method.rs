use rtdb_value::error::{Anomaly, Result};

/// How an approximate index selects candidates.
/// IVF is the only method: each generation is a pure function of its trie, so it is byte-deterministic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Method { Ivf }

impl Method {
    pub fn name(self) -> &'static str { match self { Self::Ivf => "ivf" } }

    pub fn parse(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "ivf" => Ok(Self::Ivf),
            _ => Err(Anomaly::from_code(crate::errors::METHOD, format!("Unknown approximate method {name}; the supported method is ivf"))),
        }
    }
}
