use std::sync::Arc;
use uuid::Uuid;

/// Ownership tag distinguishing anonymous vs authenticated callers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallerOwner {
    Anonymous,
    Authenticated(Uuid),
}

impl CallerOwner {
    pub fn from_entropy(entropy: &dyn bijection_effects::Entropy) -> rtdb_value::error::Result<Self> {
        rtdb_effects::entropy::uuid_from(entropy)
            .map(|bytes| Self::Authenticated(Uuid::from_bytes(bytes)))
            .map_err(|_| rtdb_value::errors::entropy_failed())
    }

    pub const fn anonymous() -> Self { Self::Anonymous }

    pub fn binding_prefix(self) -> String {
        match self {
            Self::Anonymous => "anon:".to_owned(),
            Self::Authenticated(id) => format!("auth:{id}:"),
        }
    }
}

/// Authenticated caller identity without post-login provenance flags (Pass N N-7d).
pub struct Caller<P> {
    pub owner: CallerOwner,
    pub principal: Arc<P>,
    pub mac: Option<[u8; 32]>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_prefix_delimits_the_session_binding() {
        assert_eq!(CallerOwner::anonymous().binding_prefix(), "anon:");
        assert_eq!(CallerOwner::Authenticated(Uuid::nil()).binding_prefix(), "auth:00000000-0000-0000-0000-000000000000:");
    }
}
