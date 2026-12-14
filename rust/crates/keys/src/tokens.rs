use async_trait::async_trait;
use rtdb_value::error::Result;
use zeroize::Zeroizing;

/// Unwrapped symmetric key material for one token key generation.
#[derive(Clone)]
pub struct TokenKeyMaterial {
    pub generation: u64,
    pub key: Zeroizing<[u8; 32]>,
}

/// Port supplying unwrapped token key generations and readability checks to the protected-read token sealer.
#[async_trait]
pub trait TokenKeyRing: Send + Sync {
    async fn current(&self) -> Result<TokenKeyMaterial>;
    async fn get(&self, number: u64) -> Result<Option<TokenKeyMaterial>>;
    async fn check_readable(&self, generation: u64) -> Result<()>;
}
