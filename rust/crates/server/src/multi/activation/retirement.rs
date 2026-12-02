use rtdb_db::RetirementReadback;
use rtdb_stream_journal::StreamJournal;

use super::*;

mod decision;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum HostedDisposalPlan {
    Uncommissioned {
        stream: Option<StreamId>,
    },
    Commissioned {
        stream: StreamId,
        terminal: Lsn,
        generation: u64,
    },
}

pub struct ApplicationRetirementEvidence {
    pub stream: Option<StreamId>,
    pub plan: Option<HostedDisposalPlan>,
    pub cut: Option<SignedApplicationCut>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Retirement {
    pub(super) epoch: NonZeroU64,
    pub(super) cut: Option<SignedApplicationCut>,
    pub(super) plan: Option<HostedDisposalPlan>,
}

impl Retirement {
    pub(super) fn valid(self, state: &State) -> bool {
        state.grants_closed
            && state.custody_cell().is_some()
            && state.custody == Custody::Unused
            && state.ranked.is_none()
            && self.cut.is_none_or(|cut| {
                cut.valid()
                    && state.floor.as_ref().is_some_and(|floor| {
                        let floor = floor.source;
                        cut.journal == floor.journal
                            && cut.stream == floor.stream
                            && cut.through >= floor.through
                            && (cut.through != floor.through || cut.root == floor.root)
                    })
            })
            && self
                .plan
                .is_none_or(|plan| self.valid_disposal_plan(state, plan))
    }

    fn valid_disposal_plan(self, state: &State, plan: HostedDisposalPlan) -> bool {
        match plan {
            HostedDisposalPlan::Uncommissioned { stream } => {
                state.floor.is_none() && self.cut.is_none()
                    && stream == state.initial_application().map(|application| application.genesis.stream_id())
            }
            HostedDisposalPlan::Commissioned {
                stream,
                terminal,
                generation,
                ..
            } => {
                generation > 0
                    && self
                        .cut
                        .is_some_and(|cut| cut.stream == stream && cut.through == terminal)
            }
        }
    }
}

impl ActivationAuthority {
    fn require_retirement_placement(&self, state: &State, deployment: Uuid) -> Result<()> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        if state.binding.revision != 1 || state.serving_cell() != Some(cell)
            || state.hosted.as_ref().is_none_or(|hosted| hosted.deployment != deployment)
        {
            return Err(conflict());
        }
        Ok(())
    }
    /// Permanently closes serving grants for the exact binding. Retries recover the
    /// original residence epoch even if its directory assignment has since advanced.
    pub async fn schedule_retirement(
        &self,
        name: &str,
        deployment: Uuid,
        residence_epoch: NonZeroU64,
    ) -> Result<NonZeroU64> {
        self.access.require_operator()?;
        let cell = self.serving_cell.ok_or_else(configuration)?;
        if deployment.is_nil() {
            return Err(conflict());
        }
        self.ensure_control_stream(name).await?;
        let state = self
            .change(name, |state| {
                let mut next = state
                    .cloned()
                    .unwrap_or_else(|| State::initial(deployment, Some(HostedInstallation {
                        deployment,
                        cell,
                        application: None,
                        reservation: None,
                    })));
                self.require_retirement_placement(&next, deployment)?;
                if next.custody != Custody::Unused || next.ranked.is_some() {
                    return Err(conflict());
                }
                if next.retirement.is_some() {
                    return Ok(None);
                }
                next.grants_closed = true;
                next.retirement = Some(Retirement {
                    epoch: residence_epoch,
                    cut: None,
                    plan: None,
                });
                Ok(Some(next))
            })
            .await?;
        state
            .retirement
            .map(|retirement| retirement.epoch)
            .ok_or_else(corrupt)
    }

    pub async fn scheduled_retirement(
        &self,
        name: &str,
        deployment: Uuid,
    ) -> Result<Option<NonZeroU64>> {
        let (_, observed) = self.read(name).await?;
        let Some(state) = observed.filter(|state| state.retirement.is_some()) else {
            return Ok(None);
        };
        self.require_retirement_placement(&state, deployment)?;
        Ok(state.retirement.map(|retirement| retirement.epoch))
    }

    /// Records the settled retirement cut, then permanently closes it once a commissioned disposal plan is authorized.
    pub async fn seal_bound_retirement(
        &self,
        name: &str,
        deployment: Uuid,
        epoch: NonZeroU64,
        journal: &StreamJournal,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let (retirement, floor) = self.retirement_source(&state, deployment, epoch)?;
        self.require_independent_application(name, journal.anchor())?;
        if floor.journal != journal.anchor().journal().0 {
            return Err(conflict());
        }
        if let Some(cut) = retirement.cut {
            if matches!(retirement.plan, Some(HostedDisposalPlan::Commissioned { .. })) {
                self.close_retiring_application(journal, cut).await?;
            }
            return Ok(cut);
        }

        let cut = self
            .settle_retiring_application(journal, floor)
            .await?;
        let state = self
            .change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                let (current, current_floor) = self.retirement_source(state, deployment, epoch)?;
                if current_floor != floor || current.cut.is_some_and(|prior| prior != cut) {
                    return Err(conflict());
                }
                if current.cut.is_some() {
                    return Ok(None);
                }
                let mut next = state.clone();
                next.retirement = Some(Retirement {
                    cut: Some(cut),
                    ..current
                });
                Ok(Some(next))
            })
            .await?;
        state
            .retirement
            .and_then(|retirement| retirement.cut)
            .ok_or_else(corrupt)
    }

    pub async fn inspect_disposal_source(
        &self,
        name: &str,
        deployment: Uuid,
        scheduled: NonZeroU64,
        journal: &StreamJournal,
    ) -> Result<ApplicationRetirementEvidence> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.require_retirement_placement(&state, deployment)?;
        let retirement = state.retirement.ok_or_else(conflict)?;
        if !decision::matches_retirement_epoch(scheduled.get(), retirement.epoch.get()) {
            return Err(conflict());
        }
        self.require_independent_application(name, journal.anchor())?;
        if state.initial_application().is_some_and(|initial| initial.journal != journal.anchor().journal().0)
        {
            return Err(conflict());
        }
        Ok(ApplicationRetirementEvidence {
            stream: state.selected_application(journal.anchor())?.map(|application| application.stream),
            plan: retirement.plan,
            cut: retirement.cut,
        })
    }

    pub async fn drain_hosted_disposal(&self, name: &str, deployment: Uuid) -> Result<()> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.require_retirement_placement(&state, deployment)?;
        if state.retirement.is_none() {
            return Err(conflict());
        }
        clock::wait_out(self.clock.as_ref(), clock::DRAIN_WINDOW).await
    }

    pub async fn authorize_hosted_disposal(
        &self,
        name: &str,
        deployment: Uuid,
        scheduled: NonZeroU64,
        readback: RetirementReadback,
    ) -> Result<()> {
        let cut = readback.cut();
        let generation = readback.generation();
        let plan = HostedDisposalPlan::Commissioned { stream: cut.stream, terminal: cut.through, generation: generation.number };
        self.store_disposal_plan(name, deployment, plan, Some((scheduled, readback))).await
    }

    pub async fn authorize_uncommissioned_disposal(&self, name: &str, deployment: Uuid, stream: Option<StreamId>) -> Result<()> {
        self.store_disposal_plan(name, deployment, HostedDisposalPlan::Uncommissioned { stream }, None).await
    }

    async fn store_disposal_plan(
        &self, name: &str, deployment: Uuid, plan: HostedDisposalPlan,
        checked: Option<(NonZeroU64, RetirementReadback)>,
    ) -> Result<()> {
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            self.require_retirement_placement(state, deployment)?;
            let retirement = state.retirement.ok_or_else(conflict)?;
            match (plan, checked) {
                (HostedDisposalPlan::Uncommissioned { .. }, None) => (),
                (HostedDisposalPlan::Commissioned { .. }, Some((scheduled, readback)))
                    if decision::admits_retirement_readback(
                        scheduled.get(), retirement.epoch.get(), retirement.cut == Some(readback.cut()),
                        readback.generation().database.as_u128(), readback.cut().stream.0,
                    ) => (),
                _ => return Err(conflict()),
            }
            if !retirement.valid_disposal_plan(state, plan) {
                return Err(conflict());
            }
            match retirement.plan {
                Some(prior) if prior == plan => Ok(None),
                Some(_) => Err(conflict()),
                None => {
                    let mut next = state.clone();
                    next.retirement = Some(Retirement {
                        plan: Some(plan),
                        ..retirement
                    });
                    Ok(Some(next))
                }
            }
        })
        .await
        .map(drop)
    }

    fn retirement_source(
        &self,
        state: &State,
        deployment: Uuid,
        epoch: NonZeroU64,
    ) -> Result<(Retirement, SignedApplicationCut)> {
        self.require_retirement_placement(state, deployment)?;
        let retirement = state
            .retirement
            .filter(|retirement| retirement.epoch == epoch)
            .ok_or_else(conflict)?;
        let floor = state.floor.as_ref().ok_or_else(conflict)?;
        Ok((retirement, floor.source))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_lineage::ApplicationStream;
    use rtdb_stream_journal::{
        Journal as _,
        testing::{Cluster, Options},
    };

    use super::*;

    #[test]
    fn retirement_persists_the_full_stream_identity() {
        let stream = StreamId(u128::MAX - 25);
        for plan in [
            HostedDisposalPlan::Uncommissioned { stream: Some(stream) },
            HostedDisposalPlan::Commissioned {
                stream, terminal: Lsn(10), generation: 1,
            },
        ] {
            let record = serde_json::to_vec(&plan).unwrap();
            assert_eq!(serde_json::from_slice::<HostedDisposalPlan>(&record).unwrap(), plan);
        }
    }

    #[tokio::test]
    async fn retirement_seals_the_commissioned_prefix_once() {
        assert_commissioned_retirement(false).await;
    }

    #[tokio::test]
    async fn managed_retirement_closes_the_authorized_cut_before_provider_disposal() {
        assert_commissioned_retirement(true).await;
    }

    async fn assert_commissioned_retirement(managed: bool) {
        use rtdb_stream_journal::{GrantChange, GrantOutcome};
        const NAME: &str = "example";
        const PRINCIPAL: &str = "urn:logkeeper:client:disposal-application";
        let control = testing::Control::start().await;
        let identity = Uuid::new_v4();
        let cell = Uuid::new_v4();
        let mut operator = testing::fast(control.authority(identity).await);
        Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
        let deployment = Uuid::new_v4();
        let epoch = NonZeroU64::new(7).unwrap();

        let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let HostedPreparation::NeedsCommissioning(genesis) = operator
            .prepare_hosted_application(NAME, deployment, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap()
        else { panic!("the first application needs commissioning"); };
        let stream = journal.create(genesis).await.unwrap();
        let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
        let first = Lsn(1);
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), first, vec![Bytes::from_static(b"commissioned")]).await.unwrap();
        operator.commission_bound_application(NAME, binding, &journal).await.unwrap();
        operator.commission_bound_application(NAME, binding, &journal).await.unwrap();
        let (_, state) = operator.read(NAME).await.unwrap();
        let floor = state.unwrap().floor.unwrap().source;
        let application = ApplicationStream { stream, anchor: journal.anchor() };
        assert_eq!(floor, SignedApplicationCut::verify(&journal.cut(stream, first).await.unwrap(), application).unwrap());
        assert!(operator.seal_bound_retirement(NAME, deployment, epoch, &journal).await.is_err());

        let unregistered = Uuid::new_v4();
        let HostedPreparation::NeedsCommissioning(candidate) = operator
            .prepare_hosted_application("unregistered", unregistered, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap()
        else { panic!("the first application needs commissioning"); };
        operator.schedule_retirement("unregistered", unregistered, epoch).await.unwrap();
        assert!(operator.prepare_hosted_application("unregistered", unregistered, &journal, HostedDurability::fixture(journal.anchor())).await.is_err());
        let uncommissioned = journal.create(candidate).await.unwrap();
        journal.seal(uncommissioned, Epoch(1)).await.unwrap();
        journal.append(uncommissioned, Epoch(1), Lsn(1), vec![Bytes::from_static(b"never published")]).await.unwrap();
        assert!(operator.commission_bound_application("unregistered", Binding { incarnation: Uuid::from_u128(uncommissioned.0), revision: 1 }, &journal).await.is_err());
        assert!(operator.seal_bound_retirement("unregistered", unregistered, epoch, &journal).await.is_err());
        assert!(operator.authorize_uncommissioned_disposal("unregistered", unregistered, Some(stream)).await.is_err());
        operator.authorize_uncommissioned_disposal("unregistered", unregistered, Some(uncommissioned)).await.unwrap();

        operator.schedule_retirement(NAME, deployment, epoch).await.unwrap();
        assert!(operator.seal_bound_retirement(NAME, deployment, NonZeroU64::new(8).unwrap(), &journal).await.is_err());
        let other_cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let alternate = StreamJournal::for_cluster(&other_cluster, PRINCIPAL).unwrap();
        assert!(operator.seal_bound_retirement(NAME, deployment, epoch, &alternate).await.is_err());
        if managed {
            let cut = journal.stabilize_writer_grant(stream).await.unwrap();
            let renew = GrantChange::Renew { expires: 1 };
            assert!(matches!(journal.change_writer_grant(&cut, 1, renew).await, Ok(GrantOutcome::Applied(_))));
        }
        let through = Lsn(2);
        journal.append(stream, Epoch(1), through, vec![Bytes::from_static(b"admitted before close")]).await.unwrap();

        let sealed = operator.seal_bound_retirement(NAME, deployment, epoch, &journal).await.unwrap();
        assert_eq!(sealed.through, through);
        let certificate = journal.cut(stream, through).await.unwrap();
        assert_eq!(sealed, SignedApplicationCut::verify(&certificate, application).unwrap());
        if !managed {
            assert!(matches!(
                journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"late")]).await,
                Err(JournalError::Fenced { .. })
            ));
        }

        let mut reopened = control.authority_as(testing::PEER, identity).await;
        Arc::get_mut(&mut reopened).unwrap().serving_cell = Some(cell);
        assert_eq!(reopened.seal_bound_retirement(NAME, deployment, epoch, &journal).await.unwrap(), sealed);
        let evidence = reopened.inspect_disposal_source(NAME, deployment, epoch, &journal).await.unwrap();
        assert_eq!(evidence.cut, Some(sealed));
        assert!(reopened.inspect_disposal_source(NAME, deployment, NonZeroU64::new(8).unwrap(), &journal).await.is_err());
        let (_, state) = reopened.read(NAME).await.unwrap();
        let state = state.unwrap();
        assert_eq!(state.retirement, Some(Retirement { epoch, cut: Some(sealed), plan: None }));
        assert_eq!(state.floor.unwrap().source, floor);
        assert_eq!(journal.cut(stream, through).await.unwrap().verified_epoch(journal.anchor()).unwrap(),
                   certificate.verified_epoch(journal.anchor()).unwrap());

        reopened.change(NAME, |state| {
            let mut next = state.unwrap().clone();
            let retirement = next.retirement.as_mut().unwrap();
            retirement.plan = Some(HostedDisposalPlan::Commissioned { stream, terminal: through, generation: 1 });
            Ok(Some(next))
        }).await.unwrap();
        for keeper in cluster.keepers() {
            cluster.prepare_recovery_ballot(PRINCIPAL, keeper, stream, Epoch(100), 17).await.unwrap();
        }
        let retiring = StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap();
        assert!(matches!(retiring.retained_prefix(stream).await, Err(JournalError::Unavailable)));
        assert_eq!(reopened.seal_bound_retirement(NAME, deployment, epoch, &retiring).await.unwrap(), sealed);
        assert!(journal.verified_writer_grant(stream).await.unwrap().is_none_or(|grant| grant.holder.is_none()));
        assert!(journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"closed")]).await.is_err());
        retiring.delete(stream).await.unwrap();
        assert_eq!(reopened.seal_bound_retirement(NAME, deployment, epoch, &journal).await.unwrap(), sealed);
    }
}
