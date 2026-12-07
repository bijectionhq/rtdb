/// Defines the fixture against the caller's key-service types, including crate-local types in unit tests.
#[macro_export]
macro_rules! local_key_service_fixture {
    () => {
        use std::{collections::BTreeMap, sync::Arc};

        use async_trait::async_trait;
        use parking_lot::Mutex;
        use {
            rtdb_budget::kernel::{KeyName as ServiceGeneration, RetirementGrant},
            rtdb_keys::{
                DataKey, GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification,
                key_state, random_key, unwrap_wrapped_key, wrap_with_key, wrapped_data_key_size,
            },
            rtdb_value::error::Result,
        };

        enum Slot {
            Live(DataKey),
            Destroyed,
        }

        fn slot_state(slot: Option<&Slot>) -> key_state::KeyState {
            match slot {
                None => key_state::KeyState::Absent,
                Some(Slot::Live(_)) => key_state::KeyState::Live,
                Some(Slot::Destroyed) => key_state::KeyState::Destroyed,
            }
        }

        #[derive(Default)]
        pub struct LocalKeyService {
            keys: Mutex<BTreeMap<ServiceGeneration, Slot>>,
        }

        impl LocalKeyService {
            pub fn with_retirement<G: RetirementGrant>(self) -> (Arc<Self>, KeyRetirement<G>) {
                KeyRetirement::for_provider(self, |service, generation| {
                    Box::pin(service.destroy_key(generation))
                })
            }

            fn with_key<T>(
                &self,
                generation: ServiceGeneration,
                operation: impl FnOnce(&DataKey) -> std::result::Result<T, KeyFailure>,
            ) -> std::result::Result<T, KeyFailure> {
                match self.keys.lock().get(&generation) {
                    Some(Slot::Live(key)) => operation(key),
                    Some(Slot::Destroyed) => Err(KeyFailure::Destroyed),
                    None => Err(KeyFailure::Unknown),
                }
            }

            async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()> {
                let mut keys = self.keys.lock();
                match key_state::destroy(slot_state(keys.get(&generation))) {
                    key_state::DestroyKey::WriteTombstone => {
                        keys.insert(generation, Slot::Destroyed);
                    }
                    key_state::DestroyKey::AlreadyDestroyed => (),
                }
                Ok(())
            }
        }

        #[async_trait]
        impl KeyService for LocalKeyService {
            fn max_wrapped_key_bytes(&self) -> Option<usize> {
                wrapped_data_key_size()
            }

            fn qualification(&self) -> Qualification {
                Qualification {
                    durable: false,
                    irreversible_destroy: true,
                    replica_in_step: false,
                }
            }

            async fn create(&self, generation: ServiceGeneration) -> Result<()> {
                let mut keys = self.keys.lock();
                match key_state::create(slot_state(keys.get(&generation))) {
                    key_state::CreateKey::Provision => {
                        keys.insert(generation, Slot::Live(random_key()?));
                        Ok(())
                    }
                    key_state::CreateKey::AlreadyLive => Ok(()),
                    key_state::CreateKey::RefuseDestroyed => Err(KeyFailure::Destroyed.into()),
                }
            }

            async fn wrap(
                &self,
                generation: ServiceGeneration,
                key: &DataKey,
                context: &[u8],
            ) -> Result<Vec<u8>> {
                self.with_key(generation, |master| {
                    wrap_with_key(master, key, context).map_err(KeyFailure::Unavailable)
                })
                .map_err(Into::into)
            }

            async fn unwrap(
                &self,
                generation: ServiceGeneration,
                wrapped: &[u8],
                context: &[u8],
            ) -> std::result::Result<DataKey, KeyFailure> {
                self.with_key(generation, |master| {
                    unwrap_wrapped_key(master, wrapped, context)
                })
            }

            async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
                Ok(match self.keys.lock().get(&generation) {
                    None => GenerationState::Absent,
                    Some(Slot::Live(_)) => GenerationState::Live,
                    Some(Slot::Destroyed) => GenerationState::Destroyed,
                })
            }
        }
    };
}

local_key_service_fixture!();
