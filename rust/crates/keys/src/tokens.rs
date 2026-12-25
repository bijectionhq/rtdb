use async_trait::async_trait;
use rtdb_value::error::Result;
use zeroize::Zeroizing;

/// Unwrapped symmetric key material for one token key generation.
#[derive(Clone)]
pub struct TokenKeyMaterial {
    pub generation: u64,
    pub key: Zeroizing<[u8; 32]>,
}

/// The key of the newest generation, the only one that seals. A key that a token named comes from [`TokenKeyRing::get`] and only
/// opens, so a token never carries an older generation on.
pub struct SealingTokenKey(TokenKeyMaterial);

impl SealingTokenKey {
    /// `newest` is of the newest generation that is installed. That is for [`TokenKeyRing::current`], which alone answers this.
    pub fn newest(newest: TokenKeyMaterial) -> Self { Self(newest) }

    pub fn material(&self) -> &TokenKeyMaterial { &self.0 }
}

/// Port supplying unwrapped token key generations and readability checks to the protected-read token sealer.
#[async_trait]
pub trait TokenKeyRing: Send + Sync {
    async fn current(&self) -> Result<SealingTokenKey>;
    async fn get(&self, number: u64) -> Result<Option<TokenKeyMaterial>>;
    async fn check_readable(&self, generation: u64) -> Result<()>;
}
