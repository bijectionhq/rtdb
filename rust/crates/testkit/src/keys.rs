use {rtdb_keys::lineage::{LineageKeys, LineageSecret, LineageSecrets, ObjectNameKey}, rtdb_value::{error::Result, id::StatsSeed}};

const SECRET: [u8; 32] = [0x5a; 32];

pub fn lineage_keys() -> LineageKeys {
    LineageKeys::derive(&SECRET).expect("the fixed test secret derives a key")
}

pub fn object_name_key() -> ObjectNameKey {
    ObjectNameKey::derive(&SECRET).expect("the fixed test secret derives a key")
}

pub fn stats_seed() -> StatsSeed {
    rtdb_keys::lineage::derive_stats_seed(&SECRET).expect("the fixed test secret derives a seed")
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TestLineageSecret;

impl LineageSecret for TestLineageSecret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async { Ok(SECRET) })
    }
}

impl LineageSecrets for TestLineageSecret {
    fn of(&self, _database: [u8; 16]) -> std::sync::Arc<dyn LineageSecret> { std::sync::Arc::new(Self) }
}
