/// Defines the fixture against the caller’s keyring types, including crate-local types in unit tests.
#[macro_export]
macro_rules! keyring_fixtures {
    ($keyrings:path) => {
        use std::{sync::Arc, time::Duration};

        use keyhome::{BootClock, Key32, KeyBucket, KeyHome, LineageSecrets, MemoryKeyBucket, MemoryKms};
        use rtdb_store::error::{Error, Result};
        use $keyrings as fixture_keyrings;
        use fixture_keyrings::{LeaseClock, UnitKeyrings};

        /// Keyrings in a key home held in memory under a KMS held in memory, for tests.
        pub async fn memory_keyrings(clock: Arc<dyn LeaseClock>) -> Result<Arc<UnitKeyrings>> {
            let (primary, secondary): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) =
                (Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")));
            let home = KeyHome::open("memory", primary, secondary).await
                .map_err(|error| Error::Task(format!("The memory key home does not open: {error}")))?;
            let kms = Arc::new(MemoryKms::new(Key32::random().map_err(|error| Error::Task(error.to_string()))?));
            let lineages = Arc::new(LineageSecrets::with_clock(Arc::new(home), kms, Arc::clone(&clock)));
            Ok(Arc::new(UnitKeyrings::with_clock(lineages, clock)))
        }

        /// [`memory_keyrings`] on the boot clock, for a caller that cannot await: a key home in memory opens without I/O.
        pub fn boot_clock_keyrings() -> Arc<UnitKeyrings> {
            futures::executor::block_on(memory_keyrings(Arc::new(BootClock))).expect("a key home in memory opens")
        }


        /// A lease clock a test moves by hand.
        #[derive(Default)]
        pub struct ManualClock(parking_lot::Mutex<Duration>);

        impl ManualClock {
            pub fn advance(&self, by: Duration) {
                *self.0.lock() += by;
            }
        }

        impl LeaseClock for ManualClock {
            fn now(&self) -> Duration {
                *self.0.lock()
            }
        }
    };
}

keyring_fixtures!(rtdb_unit_store::keyrings);
