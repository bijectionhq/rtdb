//! The domain keystore port as used by key custody.
pub use rtdb_domain::keystore::{KeyPosture, Keystore, WrapContext};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bucket::MemoryKeystore, random_key};

    #[tokio::test]
    async fn a_wrapped_key_opens_in_either_region_and_only_under_its_own_context() {
        let entropy = rtdb_effects::system::entropy();
        let (serving, recovery) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", entropy.clone()).unwrap();
        let context = |generation: &str| WrapContext::from([("domain", "d".to_owned()), ("generation", generation.to_owned())]);
        let key = random_key(entropy.as_ref()).unwrap();
        let wrapped = serving.wrap(&key, &context("1")).await.unwrap();
        for keystore in [&serving, &recovery] {
            assert_eq!(*keystore.unwrap(&wrapped, &context("1")).await.unwrap(), *key);
            assert!(keystore.unwrap(&wrapped, &context("2")).await.is_err());
        }
    }
}
