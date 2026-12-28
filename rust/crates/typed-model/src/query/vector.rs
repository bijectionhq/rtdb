use rtdb_schema::model::F64;

use super::Nearness;

impl Nearness {
    pub fn resolve(request: Option<Self>, declared: Option<F64>) -> Self {
        request.unwrap_or(Self::Approximate { recall: declared.unwrap_or(F64(0.95)) })
    }

    pub fn requires_exact(self) -> bool {
        match self {
            Self::Exact => true,
            Self::Approximate { recall } => recall.0 == 1.0,
        }
    }
}
