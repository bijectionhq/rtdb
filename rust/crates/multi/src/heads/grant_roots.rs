use rtdb_cell::grant_roots::rotations;
use tokio_util::sync::CancellationToken;

use super::NodeHeads;

impl NodeHeads {
    pub(crate) fn roots_rotated(&self, version: u64) {
        if let Some(watch) = self.pool_watch.get() {
            watch.roots.roots_rotated(version);
        }
    }

    pub(crate) async fn follow_grant_roots(&self, cancellation: CancellationToken) {
        let Some(watch) = self.pool_watch.get() else { return };
        let Some(rotations) = rotations(self.logs.as_ref(), &watch.pool) else { return };
        watch.roots.follow(rotations, cancellation).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use rtdb_cell::grant_roots::{GrantRoots, GrantSource};
    use rtdb_keys::storage::crypt::due_signing::DueSigningKeys;
    use rtdb_session::auth::grant_follower::RootFollower;
    use rtdb_store::directory::{FileStore, Pool, Registers};
    use rtdb_types::{Timestamp, capability::{DueSigner, Target}};

    fn pool_tls_key() -> rcgen::KeyPair {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["pool.example".into()]).unwrap().self_signed(&key).unwrap();
        crate::tls::pool_identity(cert.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
        key
    }

    #[tokio::test]
    async fn rotating_pool_tls_leaves_dedicated_due_tickets_valid_and_refuses_tls_signed_tickets() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let kms = Arc::new(MemoryKms::new(Key32::new([2; 32])));
        let home = || DueSigningKeys::new("domain", "cell", "pool", primary.clone(), replica.clone(), kms.clone()).unwrap();
        let root = home().stage(1).await.unwrap().root();
        let clock = crate::process_runtime::process_clock();
        let store = Arc::new(FileStore::in_memory());
        let pool = Pool::new("pool");
        GrantRoots::new(store.clone()).replace_due(&pool, root).await.unwrap();
        let registers = Registers::new(store);
        let node = || RootFollower::new(clock, GrantSource::new(registers.clone(), pool.clone(), home()));
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let old_tls = pool_tls_key().serialize_der();
        let before = node();
        before.for_version(1).await.unwrap();
        let ticket = before.issue_due("cell", "pool", db, cert, now).await.unwrap();

        let new_tls = pool_tls_key().serialize_der();
        assert_ne!(old_tls, new_tls);
        let after = node();
        let current = after.for_version(1).await.unwrap().due_root().unwrap().unwrap();
        assert!(ticket.admit(&current, target, cert, now).is_some());
        assert_eq!(after.issue_due("cell", "pool", db, cert, now).await.unwrap(), ticket);

        let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"rtdb/due-ticket-key/v1").extract(&old_tls);
        let mut seed = zeroize::Zeroizing::new([0; 32]);
        prk.expand(&[b"cell/pool"], ring::hkdf::HKDF_SHA256).unwrap().fill(seed.as_mut()).unwrap();
        for version in [0, current.version] {
            let forged = DueSigner::new(version, &seed).issue("cell", "pool", db, cert, now).unwrap();
            assert!(forged.admit(&current, target, cert, now).is_none());
        }
    }
}
