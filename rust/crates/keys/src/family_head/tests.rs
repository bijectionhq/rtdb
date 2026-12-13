use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use parking_lot::Mutex;

use super::*;

struct Journal {
    family: FamilyAddress,
    entries: Mutex<Vec<HeadIdentity>>,
    unavailable: AtomicBool,
    lose_reply: AtomicBool,
}

#[async_trait]
impl FamilyWitness for Journal {
    async fn read_index(&self, family: &FamilyAddress) -> Result<Option<HeadIdentity>> {
        assert_eq!(family, &self.family);
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "No witness quorum"));
        }
        Ok(self.entries.lock().last().copied())
    }

    async fn committed_at(&self, family: &FamilyAddress, revision: u64) -> Result<HeadIdentity> {
        assert_eq!(family, &self.family);
        Ok(self.entries.lock()[(revision - 1) as usize])
    }

    async fn compare_and_advance(
        &self, family: &FamilyAddress, expected: Option<HeadIdentity>, successor: HeadIdentity,
    ) -> Result<()> {
        assert_eq!(family, &self.family);
        let mut entries = self.entries.lock();
        if entries.last().copied() != expected {
            return Err(Anomaly::from_code(KEY_HOME, "Concurrent family advance"));
        }
        entries.push(successor);
        if self.lose_reply.swap(false, SeqCst) {
            self.unavailable.store(true, SeqCst);
            Err(Anomaly::from_code(KEY_HOME, "Family advance reply lost"))
        } else {
            Ok(())
        }
    }
}

struct Region {
    name: &'static str,
    headers: Mutex<Vec<FamilyHeader>>,
    unavailable: AtomicBool,
    return_other_header: AtomicBool,
}

#[async_trait]
impl FamilyMaterial for Region {
    fn region(&self) -> &str { self.name }

    async fn prepare(&self, header: &FamilyHeader) -> Result<()> {
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "Unavailable region"));
        }
        let mut headers = self.headers.lock();
        if !headers.contains(header) {
            headers.push(header.clone());
        }
        Ok(())
    }

    async fn open(&self, family: &FamilyAddress, head: HeadIdentity) -> Result<FamilyHeader> {
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "Unavailable region"));
        }
        let return_other_header = self.return_other_header.load(SeqCst);
        self.headers.lock().iter()
            .find(|header| return_other_header || (header.family() == family && header.identity() == head))
            .cloned()
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Unknown family head"))
    }
}

fn region(name: &'static str) -> Arc<Region> {
    Arc::new(Region {
        name,
        headers: Mutex::default(),
        unavailable: AtomicBool::new(false),
        return_other_header: AtomicBool::new(false),
    })
}

fn family_head() -> (FamilyHead, Arc<Journal>, Arc<Region>, Arc<Region>) {
    let family = FamilyAddress { domain: StorageDomain::new("test").unwrap(), founder: Uuid::from_u128(42) };
    let journal = Arc::new(Journal {
        family: family.clone(),
        entries: Mutex::default(),
        unavailable: AtomicBool::new(false),
        lose_reply: AtomicBool::new(false),
    });
    let serving = region("serving");
    let recovery = region("recovery");
    let home = FamilyHead::new(family, journal.clone(), serving.clone(), recovery.clone()).unwrap();
    (home, journal, serving, recovery)
}

fn successor(home: &FamilyHead, previous: Option<HeadIdentity>, operation: u8) -> FamilyHeader {
    FamilyHeader::successor(home.family.clone(), previous, [operation; 32], [9; 32]).unwrap()
}

#[tokio::test]
async fn incomplete_preparation_never_commits_a_family_head() {
    let (home, journal, serving, recovery) = family_head();
    let candidate = successor(&home, None, 1);
    serving.prepare(&candidate).await.unwrap();
    recovery.unavailable.store(true, SeqCst);

    assert!(home.commit(&candidate).await.is_err());
    assert_eq!(serving.headers.lock().as_slice(), [candidate.clone()]);
    assert!(journal.entries.lock().is_empty());
    assert!(home.read().await.is_err());

    recovery.unavailable.store(false, SeqCst);
    assert_eq!(home.commit(&candidate).await.unwrap(), AdvanceOutcome::Committed(candidate.identity()));
    assert_eq!(recovery.headers.lock().as_slice(), [candidate]);
}

#[tokio::test]
async fn competing_preparations_and_lost_reply_resolve_at_the_original_revision() {
    let (home, journal, serving, recovery) = family_head();
    let winner = successor(&home, None, 1);
    let loser = successor(&home, None, 2);
    serving.prepare(&winner).await.unwrap();
    serving.prepare(&loser).await.unwrap();
    recovery.prepare(&loser).await.unwrap();
    recovery.prepare(&winner).await.unwrap();

    journal.lose_reply.store(true, SeqCst);
    assert!(home.commit(&winner).await.is_err());
    journal.unavailable.store(false, SeqCst);
    let later = successor(&home, Some(winner.identity()), 3);
    assert_eq!(home.commit(&later).await.unwrap(), AdvanceOutcome::Committed(later.identity()));

    recovery.unavailable.store(true, SeqCst);
    assert_eq!(home.commit(&winner).await.unwrap(), AdvanceOutcome::Committed(winner.identity()));
    assert_eq!(home.commit(&loser).await.unwrap(), AdvanceOutcome::Superseded { winner: winner.identity() });
    assert_eq!(home.read().await.unwrap(), later);
    assert_eq!(journal.entries.lock().len(), 2);
}

#[tokio::test]
async fn family_head_opens_only_the_quorum_selected_digest() {
    let (home, journal, serving, recovery) = family_head();
    let stale = successor(&home, None, 1);
    let current = successor(&home, Some(stale.identity()), 2);
    home.commit(&stale).await.unwrap();
    home.commit(&current).await.unwrap();

    serving.return_other_header.store(true, SeqCst);
    assert_eq!(home.read().await.unwrap(), current);
    recovery.unavailable.store(true, SeqCst);
    assert!(home.read().await.is_err());
    serving.unavailable.store(true, SeqCst);
    recovery.unavailable.store(false, SeqCst);
    assert_eq!(home.read().await.unwrap(), current);

    journal.unavailable.store(true, SeqCst);
    assert!(home.read().await.is_err());
}

#[test]
fn family_header_binds_scope_predecessor_operation_and_root() {
    let (home, _, _, _) = family_head();
    let genesis = successor(&home, None, 1);
    let head = successor(&home, Some(genesis.identity()), 2);
    let mut founder = home.family.clone();
    founder.founder = Uuid::from_u128(43);
    let mut domain = home.family.clone();
    domain.domain = StorageDomain::new("other").unwrap();
    let different_predecessor = successor(&home, None, 3);
    for different in [
        FamilyHeader::successor(founder, head.predecessor(), head.operation(), head.state_root()).unwrap(),
        FamilyHeader::successor(domain, head.predecessor(), head.operation(), head.state_root()).unwrap(),
        successor(&home, Some(different_predecessor.identity()), 2),
        successor(&home, head.predecessor(), 3),
        FamilyHeader::successor(home.family.clone(), head.predecessor(), head.operation(), [8; 32]).unwrap(),
    ] {
        assert_ne!(head.identity().digest, different.identity().digest);
    }
    assert!(FamilyHeader::successor(home.family.clone(), Some(HeadIdentity {
        revision: u64::MAX, digest: [0; 32],
    }), [2; 32], [9; 32]).is_err());
}
