use crate::feeds::CustodyContributors;
use async_trait::async_trait;
use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_cell::database_handle::custody_reads::settlement::SettlementRead;
use rtdb_fold_persisted::custody_release::{CustodyGroupId, CustodyRelease};
use rtdb_fold_persisted::custody_release::{CustodyWriterFence, TrustedCustodyCommand, TrustedCustodyRelease};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, position::WireBasis as Basis};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

use rtdb_cell::database_handle::read_files::DatabaseFiles;
use std::sync::Arc;

#[async_trait]
pub(crate) trait CustodyOrdering: Send + Sync {
    fn database_id(&self) -> [u8; 16];

    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<CapturedHead>;

    fn custody_read_resources(&self) -> (&DatabaseFiles, &Arc<rtdb_budget::memory::MemoryBudget>);

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()>;
    /// A query view of the attachment at `source`, as a ranked custody capture reads it.
    async fn query(&self, source: crate::cut::QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken) -> Result<crate::QueryView>;

    /// Waits until the attachment's reads may deliver what the custody `groups` cover.
    async fn check_read_delivery(&self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()>;
}
use rtdb_auth::Clock;

mod mounted;
mod original;
#[cfg(test)]
mod fixture;

pub use mounted::{
    CapturedCustodyRank, CustodyAttachment, CustodyProviderInstallation, CustodyProviderMount, CustodyProviderSlot,
    CustodyResponseOwner, MountedEpochRetirement, MountedFactRetirement, MountedResponseRelease,
};
use original::AttachedCustodyCarrierLog;

use rtdb_cell::custody_retirement::{CarrierObservation, release_unavailable};
use rtdb_fold_persisted::custody_release::{CustodyCarrierAuthority, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponseAdmission, CustodyResponsePart};

/// The installed adapter binds the original source to the exact database attachment and verifies
/// the original writer, response registration and admitted carrier at a current source barrier.
/// Disposed requires a positive durable transport terminal.
#[async_trait]
trait CustodyCarrierLog: Send + Sync {
    fn authority(&self, attachment: &dyn CustodyOrdering) -> Result<CustodyCarrierAuthority>;
    async fn writer_fence(&self, cancellation: &CancellationToken) -> Result<CustodyWriterFence>;
    async fn observe(
        &self,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<CarrierObservation>;
}

pub struct ResponseRelease<'a> {
    driver: &'a dyn CustodyOrdering,
    original: &'a dyn CustodyCarrierLog,
    clock: &'a dyn Clock,
    cancellation: &'a CancellationToken,
}

impl ResponseRelease<'_> {
    pub async fn current_custody(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.driver.current_custody(cancellation).await
    }

    /// A caller persists these coordinates at the original recovery registry before staging.
    pub async fn prepare(
        &self,
        registration: CustodyReleaseRegistration,
    ) -> Result<CustodyReleaseRegistration> {
        let head = self.current(registration.authority).await?;
        head.check_custody_release_input(registration)?;
        head.require_live_custody_group(registration.group)?;
        registration.require_live_time(self.clock.now())?;
        Ok(registration)
    }

    pub async fn stage(&self, registration: CustodyReleaseRegistration) -> Result<()> {
        self.require_live_registration(registration).await?;
        self.order(registration, CustodyReleasePhase::Private)
            .await?;
        self.check_live(registration, false).await
    }

    pub async fn promote(&self, registration: CustodyReleaseRegistration) -> Result<()> {
        self.require_live_registration(registration).await?;
        self.order(registration, CustodyReleasePhase::Promoted)
            .await?;
        self.check(registration).await
    }

    pub async fn check(&self, registration: CustodyReleaseRegistration) -> Result<()> {
        self.check_live(registration, true).await
    }

    pub async fn cancel(
        &self,
        registration: CustodyReleaseRegistration,
    ) -> Result<CustodyReleasePhase> {
        let prior = self
            .current(registration.authority)
            .await?
            .custody_release_phase(registration)?;
        if prior == Some(CustodyReleasePhase::Cancelled) {
            return Ok(CustodyReleasePhase::Cancelled);
        }
        self.require_live_registration(registration).await?;
        self.order(registration, CustodyReleasePhase::Cancelled)
            .await?;
        Ok(CustodyReleasePhase::Cancelled)
    }

    pub async fn dispose(
        &self,
        registration: CustodyReleaseRegistration,
    ) -> Result<CustodyReleasePhase> {
        if let Some(terminal) = self
            .current(registration.authority)
            .await?
            .custody_release_phase(registration)?
            .filter(|phase| phase.terminal())
        {
            return Ok(terminal);
        }
        let CarrierObservation::Disposed { evidence_sha256 } = self.observe(registration).await?
        else {
            return Err(release_unavailable());
        };
        let terminal = CustodyReleasePhase::Disposed { evidence_sha256 };
        match self.order(registration, terminal).await {
            Ok(()) => Ok(terminal),
            Err(error) if error.code == "rtdb/custody-release" => self
                .current(registration.authority)
                .await?
                .custody_release_phase(registration)?
                .filter(|phase| phase.terminal())
                .ok_or(error),
            Err(error) => Err(error),
        }
    }

    pub async fn drained(
        &self,
        authority: CustodyCarrierAuthority,
        group: CustodyGroupId,
        revoked_at: Basis,
        inventory_sha256: [u8; 32],
    ) -> Result<bool> {
        let head = self.current(authority).await?;
        head.custody_releases_drained(group, revoked_at, inventory_sha256)
    }

    pub async fn check_all(
        &self,
        expected: &BTreeSet<(CustodyGroupId, [u8; 32])>,
        registrations: &[CustodyReleaseRegistration],
    ) -> Result<()> {
        self.check_contributors(expected, registrations, None).await
            .map(drop)
    }

    async fn check_contributors(
        &self,
        expected: &CustodyContributors,
        registrations: &[CustodyReleaseRegistration],
        generation: Option<u64>,
    ) -> Result<CustodyWriterFence> {
        if expected.len() > 512
            || expected.len() != registrations.len()
            || registrations.iter().any(|registration| {
                !expected.contains(&(registration.group, registration.occurrence))
            })
        {
            return Err(release_unavailable());
        }
        self.check_registrations(registrations, true, generation)
            .await
    }

    async fn check_live(
        &self,
        registration: CustodyReleaseRegistration,
        promoted: bool,
    ) -> Result<()> {
        self.check_registrations(&[registration], promoted, None)
            .await.map(drop)
    }

    async fn check_registrations(
        &self,
        registrations: &[CustodyReleaseRegistration],
        promoted: bool,
        generation: Option<u64>,
    ) -> Result<CustodyWriterFence> {
        let Some(first) = registrations.first() else {
            return Err(release_unavailable());
        };
        if registrations.len() > 512 {
            return Err(release_unavailable());
        }
        let mut groups = BTreeSet::new();
        let mut attempts = BTreeSet::new();
        for &registration in registrations {
            if registration.authority != first.authority
                || registration.part != first.part
                || registration.expires_at != first.expires_at
                || !attempts.insert(registration.attempt())
            {
                return Err(release_unavailable());
            }
            self.require_live_registration(registration).await?;
            groups.insert(registration.group);
        }
        let (head, writer) = self.current_with_writer(first.authority).await?;
        for &registration in registrations {
            head.require_live_custody_group(registration.group)?;
            match head.custody_release_phase(registration)? {
                Some(CustodyReleasePhase::Promoted) => (),
                Some(CustodyReleasePhase::Private) if !promoted => (),
                _ => return Err(release_unavailable()),
            }
        }
        self.driver
            .check_custody_release_delivery(&groups, &writer, generation, self.cancellation)
            .await?;
        self.require_authority(first.authority)?;
        first.require_live_time(self.clock.now())?;
        Ok(writer)
    }

    async fn current(&self, authority: CustodyCarrierAuthority) -> Result<CapturedHead> {
        self.current_with_writer(authority)
            .await
            .map(|(head, _)| head)
    }

    async fn current_with_writer(
        &self,
        authority: CustodyCarrierAuthority,
    ) -> Result<(CapturedHead, CustodyWriterFence)> {
        self.require_authority(authority)?;
        let writer = self.original.writer_fence(self.cancellation).await?;
        let custody = self.driver;
        let head = custody.current_custody(self.cancellation).await?;
        self.require_authority(authority)?;
        if !writer_matches(custody, &head, &writer, self.clock.now(), self.cancellation).await? {
            return Err(release_unavailable());
        }
        Ok((head, writer))
    }

    fn require_authority(&self, authority: CustodyCarrierAuthority) -> Result<()> {
        if self.cancellation.is_cancelled()
            || self.original.authority(self.driver)? != authority
            || self.driver.database_id() != authority.database_id
        {
            return Err(release_unavailable());
        }
        Ok(())
    }

    async fn observe(
        &self,
        registration: CustodyReleaseRegistration,
    ) -> Result<CarrierObservation> {
        self.require_authority(registration.authority)?;
        let observation = self
            .original
            .observe(registration, self.cancellation)
            .await?;
        self.require_authority(registration.authority)?;
        Ok(observation)
    }

    async fn require_live_registration(
        &self,
        registration: CustodyReleaseRegistration,
    ) -> Result<()> {
        if self.observe(registration).await? == CarrierObservation::Live {
            Ok(())
        } else {
            Err(release_unavailable())
        }
    }

    async fn order(
        &self,
        registration: CustodyReleaseRegistration,
        phase: CustodyReleasePhase,
    ) -> Result<()> {
        self.require_authority(registration.authority)?;
        let writer = self.original.writer_fence(self.cancellation).await?;
        self.require_authority(registration.authority)?;
        let command = TrustedCustodyCommand::Phase(TrustedCustodyRelease {
            release: CustodyRelease {
                registration,
                phase,
            },
            writer,
        });
        self.order_command(command).await.map(drop)
    }

    async fn order_command(&self, command: TrustedCustodyCommand) -> Result<OrderedReceipt> {
        let receipt = self
            .driver
            .submit_custody_release(command, self.cancellation)
            .await?;
        match receipt.outcome {
            Outcome::Then => Ok(receipt),
            Outcome::Refused { error } => Err(error),
            Outcome::Otherwise { .. } | Outcome::StoreDenied | Outcome::StoreWriterClosed { .. } => Err(Anomaly::fault(
                "rtdb/custody-release",
                "Response release has no alternative arm",
            )),
        }
    }
}

fn custody_read<'a>(
    custody: &'a dyn CustodyOrdering, head: &'a CapturedHead, cancellation: &'a CancellationToken,
) -> Result<SettlementRead<'a>> {
    let (storage, memory) = custody.custody_read_resources();
    Ok(SettlementRead::new(head, storage, memory, cancellation))
}

async fn writer_matches(
    custody: &dyn CustodyOrdering, head: &CapturedHead, writer: &CustodyWriterFence, now: Timestamp,
    cancellation: &CancellationToken,
) -> Result<bool> {
    custody_read(custody, head, cancellation)?.writer_matches(writer, now).await
}

pub(crate) async fn check_release_cut(
    custody: &dyn CustodyOrdering,
    head: &CapturedHead,
    writer: &CustodyWriterFence,
    groups: &BTreeSet<CustodyGroupId>,
    now: Timestamp,
    cancellation: &CancellationToken,
) -> Result<()> {
    if !writer_matches(custody, head, writer, now, cancellation).await? {
        return Err(release_unavailable());
    }
    for &group in groups {
        head.require_live_custody_group(group)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_cell::database_handle::transaction::OrderedTransaction;
    use rtdb_fold_persisted::{HeadState, meta::{FoldMeta, FoldMetaView}};
    use rtdb_cell::custody_retirement::{OriginalCarrierObservations, OriginalCarrierReceipt, OriginalReceipt, OriginalWriterPoint, RegisteredCustodyResponse, original_writer_commitment};
    use rtdb_store::ObjectStore as _;
    use std::{
        num::NonZeroU64,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use rtdb_unit_store::cache::BufferPool;
    use rtdb_cell::database_handle::read_files::DatabaseFiles;
    use rtdb_tx::transact::{Cell, CustodyPlacement, CustodyPlacementCommitments, Op, Row, Transact, TransactState, ValidTime, Window};
    use rtdb_format::protected_row::CustodyPayload;
    use {
        rtdb_value::{id::{EntityId, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value},
        rtdb_budget::memory::MemoryBudget,
        rtdb_keys::claims::ClaimSealer,
    };
    use tokio::sync::Mutex;

    use super::*;
    use super::fixture::apply_test_transaction;
    use crate::connection::Writer;

    const DATABASE_ID: [u8; 16] = [1; 16];
    const GROUP: CustodyGroupId = [2; 16];

    fn head(store: &Arc<dyn rtdb_unit_store::ObjectStore>) -> HeadState {
        HeadState::empty(rtdb_columnar::object_keys::legacy_database_id(uuid::Uuid::from_bytes(DATABASE_ID)), FoldMeta::new(DATABASE_ID), store,
            rtdb_fold_persisted::pages::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), Default::default(), rtdb_testkit::keys::lineage_keys())
    }

    struct TestClock;
    impl Clock for TestClock {
        fn now(&self) -> Timestamp {
            Timestamp(10)
        }
    }

    struct Driver {
        state: Mutex<TransactState>,
        storage: DatabaseFiles,
        memory: Arc<MemoryBudget>,
        lose_reply: AtomicBool,
    }

    #[async_trait]
    impl Writer for Driver {
        async fn transact(&self, request: OrderedTransaction, _: &CancellationToken) -> Result<OrderedReceipt> {
            let request = request.into_kernel_request();
            let mut state = self.state.lock().await;
            let claims = ClaimSealer::new(DATABASE_ID, [3; 32]);
            let (receipt, _) = apply_test_transaction(&mut state, self.storage.engine_files(), &request, TestClock.now(), &claims).await?;
            if self.lose_reply.swap(false, Ordering::SeqCst) {
                return Err(Anomaly::new(
                    AnomalyCategory::Interrupted,
                    "test/lost-reply",
                    "Lost the committed reply",
                ));
            }
            Ok(receipt.into())
        }

        async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
            let state = self.state.lock().await;
            let keys = BTreeSet::from([rtdb_fold_persisted::persisted::ReadKey::Receipt { anchor: Default::default(), key: key.to_vec(), namespace: None }]);
            let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&self.memory)?;
            let (receipt, _) = cancellation.run_until_cancelled(rtdb_tx::transact::read_until(
                state.head(), self.storage.engine_files(), &mut admission, keys, |reads| state.tx_status(reads, key, None),
            )).await.ok_or_else(release_unavailable)??;
            Ok(receipt.into())
        }
    }

    #[async_trait]
    impl CustodyOrdering for Driver {
        fn database_id(&self) -> [u8; 16] { DATABASE_ID }

        async fn query(&self, _: crate::cut::QuerySource, _: bool, _: Timestamp, _: &CancellationToken) -> Result<crate::QueryView> {
            unreachable!()
        }

        async fn check_read_delivery(&self, _: Option<u64>, _: &BTreeSet<CustodyGroupId>, _: &CancellationToken) -> Result<()> {
            Ok(())
        }

        fn custody_read_resources(&self) -> (&DatabaseFiles, &Arc<MemoryBudget>) {
            (&self.storage, &self.memory)
        }

        async fn current_custody(&self, _: &CancellationToken) -> Result<CapturedHead> {
            Ok(self.state.lock().await.head().clone().into())
        }

        async fn submit_custody_release(
            &self,
            command: TrustedCustodyCommand,
            cancellation: &CancellationToken,
        ) -> Result<OrderedReceipt> {
            self.transact(rtdb_cell::database_handle::transaction::custody_command(command)?, cancellation).await
        }

        async fn check_custody_release_delivery(
            &self,
            groups: &BTreeSet<CustodyGroupId>,
            writer: &CustodyWriterFence,
            generation: Option<u64>,
            cancellation: &CancellationToken,
        ) -> Result<()> {
            if generation == Some(7) {
                return Err(rtdb_keys::plaintext_delivery::erased_under_view());
            }
            let head = self.current_custody(cancellation).await?;
            check_release_cut(self, &head, writer, groups, head.cut().system_time, cancellation).await
        }

        async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
            self.original_custody_receipt(key, basis, cancellation).await
        }

        async fn original_custody_receipt(&self, key: &[u8], _: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
            self.tx_status(key, cancellation).await
        }
    }

    struct Carrier {
        writer: OriginalReceipt,
        observation: Mutex<Option<OriginalCarrierReceipt>>,
    }

    #[async_trait]
    impl OriginalCarrierObservations for Carrier {
        async fn confirmed_writer(
            &self,
            _: CustodyCarrierAuthority,
            _: &CancellationToken,
        ) -> Result<OriginalReceipt> {
            Ok(self.writer.clone())
        }

        async fn registered_response(
            &self,
            _: CustodyCarrierAuthority,
            _: CustodyResponsePart,
            _: &CancellationToken,
        ) -> Result<RegisteredCustodyResponse> {
            Err(release_unavailable())
        }

        async fn registered_carrier(
            &self,
            registration: CustodyReleaseRegistration,
            _: &CancellationToken,
        ) -> Result<OriginalCarrierReceipt> {
            self.observation
                .lock()
                .await
                .as_ref()
                .filter(|observed| observed.registration == registration)
                .cloned()
                .ok_or_else(release_unavailable)
        }
    }

    fn witness(receipt: &OrderedReceipt) -> OriginalReceipt {
        OriginalReceipt {
            key: receipt.key.clone(),
            basis: receipt.basis,
            system_time: receipt.system_time,
        }
    }

    fn request(key: u8, ops: Vec<Op>) -> Transact {
        Transact {
            key: vec![key; 16],
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops,
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
        }
    }

    #[tokio::test]
    async fn response_terminal_recovers_after_fence_lost_reply_and_registry_removal() {
        let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let memory = MemoryBudget::new(1 << 27);
        let driver = Driver {
            state: Mutex::new(TransactState::new(head(&store), Arc::clone(&memory))),
            storage: Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock)).into(),
            memory,
            lose_reply: AtomicBool::new(false),
        };
        let cancellation = CancellationToken::new();
        let writer = OriginalWriterPoint {
            table: TableRef::new("public", "installation"),
            id: EntityId::Integer(1),
            valid_at: Timestamp(0),
        };
        let writer_receipt = driver
            .transact(
                request(
                    1,
                    vec![Op::Put {
                        table: writer.table.clone(),
                        if_absent: false,
                        rows: vec![Row {
                            id: writer.id.clone(),
                            valid: Some(ValidTime::Literal(Interval::ALL)),
                            cells: StructFields::from([(
                                "writer".into(),
                                Cell::Value(Value::I64(1)),
                            )]),
                            custody_group: None,
                            custody_payload: None,
                            protected_columns: Vec::new(),
                        }],
                    }],
                ).into(),
                &cancellation,
            )
            .await
            .unwrap();
        let row = Row {
            id: EntityId::Integer(1),
            valid: None,
            cells: StructFields::new(),
            custody_group: Some(GROUP),
            protected_columns: vec!["carrier".into()],
            custody_payload: Some(CustodyPayload {
                binding: [3; 32],
                envelope: vec![1],
            }),
        };
        let placed = driver
            .transact(
                request(
                    2,
                    vec![
                        Op::CreateCustodyGroup { group: GROUP },
                        Op::PlaceCustodyRow {
                            table: TableRef::new("public", "documents"),
                            row,
                            placement: CustodyPlacement {
                                placement_id: [4; 16],
                                reservation: None,
                                derived: None,
                                carrier_column: "carrier".into(),
                                link_column: None,
                                commitments: Some(CustodyPlacementCommitments {
                                    carrier_sha256: [5; 32],
                                    link_sha256: None,
                                }),
                            },
                        },
                    ],
                ).into(),
                &cancellation,
            )
            .await
            .unwrap();
        assert_eq!(placed.outcome, Outcome::Then);
        let head = driver.state.lock().await.head().clone();
        let occurrence = head
            .meta
            .custody_placements(head.cut().basis)
            .next()
            .unwrap()
            .occurrence
            .unwrap()
            .commitment(GROUP);
        let registration = CustodyReleaseRegistration {
            authority: CustodyCarrierAuthority {
                database_id: DATABASE_ID,
                source_history: [6; 32],
                installation: [7; 16],
                registry: [8; 32],
                original_writer: original_writer_commitment([7; 16], &writer_receipt.key),
            },
            group: GROUP,
            original: occurrence,
            occurrence,
            carrier_receipt_sha256: witness(&placed).commitment(),
            expires_at: Timestamp(50),
            part: CustodyResponsePart {
                transport_history: [10; 16],
                producer: [11; 16],
                consumer: [12; 16],
                response: [13; 16],
                ordinal: NonZeroU64::MIN,
            },
        };
        let carrier = Carrier {
            writer: witness(&writer_receipt),
            observation: Mutex::new(None),
        };
        let original =
            AttachedCustodyCarrierLog::new(&driver, registration.authority, writer, &carrier)
                .unwrap();
        let release = ResponseRelease {
            driver: &driver,
            original: &original,
            clock: &TestClock,
            cancellation: &cancellation,
        };
        assert_eq!(release.prepare(registration).await.unwrap(), registration);
        assert!(release.stage(registration).await.is_err());
        *carrier.observation.lock().await = Some(OriginalCarrierReceipt {
            registration,
            receipt: witness(&placed),
            observation: CarrierObservation::Live,
        });
        let wrong_carrier = OriginalCarrierReceipt {
            registration,
            receipt: witness(&writer_receipt),
            observation: CarrierObservation::Live,
        };
        let prior = carrier.observation.lock().await.replace(wrong_carrier);
        assert!(release.stage(registration).await.is_err());
        *carrier.observation.lock().await = prior;
        release.stage(registration).await.unwrap();
        release.promote(registration).await.unwrap();
        let expected = [(GROUP, occurrence)].into();
        release.check_all(&expected, &[registration]).await.unwrap();
        assert_eq!(
            release
                .check_contributors(&expected, &[registration], Some(7))
                .await
                .unwrap_err(),
            rtdb_keys::plaintext_delivery::erased_under_view()
        );
        let incomplete = [(GROUP, occurrence), ([99; 16], [99; 32])].into();
        assert!(
            release
                .check_all(&incomplete, &[registration])
                .await
                .is_err()
        );
        let inventory_sha256 = head.meta.custody_inventory(GROUP).unwrap().sha256;
        let fenced = driver
            .transact(
                request(
                    3,
                    vec![Op::RevokeCustodyGroup {
                        group: GROUP,
                        inventory_sha256,
                    }],
                ).into(),
                &cancellation,
            )
            .await
            .unwrap();
        assert_eq!(fenced.outcome, Outcome::Then);
        assert!(
            !release
                .drained(
                    registration.authority,
                    GROUP,
                    fenced.basis,
                    inventory_sha256
                )
                .await
                .unwrap()
        );
        assert!(
            release
                .drained(registration.authority, GROUP, fenced.basis, [42; 32])
                .await
                .is_err()
        );
        assert!(release.check(registration).await.is_err());
        assert!(release.cancel(registration).await.is_err());
        assert!(release.dispose(registration).await.is_err());
        assert!(
            !driver
                .state.lock().await.head()
                .meta
                .custody_releases_drained(GROUP)
        );

        *carrier.observation.lock().await = Some(OriginalCarrierReceipt {
            registration,
            receipt: witness(&placed),
            observation: CarrierObservation::Disposed {
                evidence_sha256: [14; 32],
            },
        });
        driver.lose_reply.store(true, Ordering::SeqCst);
        assert_eq!(
            release.dispose(registration).await.unwrap_err().code,
            "test/lost-reply"
        );
        *carrier.observation.lock().await = None;
        {
            let mut state = driver.state.lock().await;
            *state = TransactState::new(state.head().clone(), Arc::clone(state.memory()));
        }
        assert_eq!(
            release.dispose(registration).await.unwrap(),
            CustodyReleasePhase::Disposed {
                evidence_sha256: [14; 32]
            }
        );
        assert!(
            driver
                .state.lock().await.head()
                .meta
                .custody_releases_drained(GROUP)
        );
        assert!(
            release
                .dispose(CustodyReleaseRegistration {
                    expires_at: Timestamp(51),
                    ..registration
                })
                .await
                .is_err()
        );
        assert!(
            release
                .dispose(CustodyReleaseRegistration {
                    occurrence: [15; 32],
                    ..registration
                })
                .await
                .is_err()
        );
    }
}
