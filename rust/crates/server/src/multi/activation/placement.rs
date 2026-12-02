use std::{future::{Future, pending}, num::NonZeroU64, time::Duration};

use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{Epoch, Journal, JournalError, Lsn, StreamJournal};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ActivationAuthority, Binding, HostedDurability, HostedReservation, ServingApplication, State, TransitionRead, clock, conflict, configuration, corrupt, journal_error, unavailable};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedParkOrder {
    pub operation_id: Uuid,
    pub binding: Binding,
    pub cell: Uuid,
    pub serving_epoch: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedWakeOrder {
    pub operation_id: Uuid,
    pub attempt: NonZeroU64,
    pub park: HostedParkOrder,
    pub cell: Uuid,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedWakeReplacement {
    pub previous: HostedWakeOrder,
    pub next: HostedWakeOrder,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct HostedParkState {
    pub order: HostedParkOrder,
    pub closing: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub through: Option<Lsn>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_wake: Option<HostedWakeOrder>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceGrantDrain {
    park: HostedParkOrder,
    census: GrantCensus,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GrantCensus {
    cohort: Vec<Uuid>,
    remaining: Vec<Uuid>,
}

impl GrantCensus {
    pub(super) fn observe(prior: Option<&Self>, mut remaining: Vec<Uuid>) -> Result<Self> {
        remaining.sort_unstable();
        if remaining.iter().any(Uuid::is_nil) || remaining.windows(2).any(|p| p[0] == p[1]) || remaining.len() > 64 {
            return Err(conflict());
        }
        let Some(prior) = prior else {
            return Ok(Self { cohort: remaining.clone(), remaining });
        };
        if remaining.iter().any(|id| prior.cohort.binary_search(id).is_err()) { return Err(conflict()); }
        let mut census = prior.clone();
        census.remaining.retain(|id| remaining.binary_search(id).is_ok());
        Ok(census)
    }

    pub(super) fn drained(&self) -> bool { self.remaining.is_empty() }

    pub(super) fn valid(&self) -> bool {
        self.cohort.len() <= 64 && self.cohort.iter().all(|id| !id.is_nil())
            && self.cohort.windows(2).all(|pair| pair[0] < pair[1])
            && self.remaining.windows(2).all(|pair| pair[0] < pair[1])
            && self.remaining.iter().all(|id| self.cohort.binary_search(id).is_ok())
    }
}

impl State {
    fn source_grants_released(&self, park: HostedParkOrder) -> bool {
        self.source_grant_drain.as_ref().is_some_and(|drain| drain.park == park && drain.census.drained())
    }
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Placement {
    Draining {
        park: HostedParkOrder,
        seal_epoch: Option<Epoch>,
        selected_wake: Option<HostedWakeOrder>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant_expiry: Option<clock::GrantExpiry>,
    },
    Parked { park: HostedParkOrder, cut: SignedApplicationCut, selected_wake: Option<HostedWakeOrder> },
    Starting { wake: HostedWakeOrder, cut: SignedApplicationCut },
    Refencing {
        wake: HostedWakeOrder, cut: SignedApplicationCut, fence_epoch: Option<Epoch>,
        wait_for_writer: bool,
    },
    Assigned {
        wake: HostedWakeOrder,
        cut: SignedApplicationCut,
        #[serde(skip_serializing_if = "Option::is_none")]
        first_writer_epoch: Option<Epoch>,
    },
}

impl Placement {
    pub(super) fn first_writer_epoch(self) -> Option<Epoch> {
        match self {
            Self::Assigned { first_writer_epoch, .. } => first_writer_epoch,
            _ => None,
        }
    }

    fn park(self) -> HostedParkOrder {
        match self {
            Self::Draining { park, .. } | Self::Parked { park, .. } => park,
            Self::Starting { wake, .. } | Self::Refencing { wake, .. } | Self::Assigned { wake, .. } => wake.park,
        }
    }

    pub(super) fn cut(self) -> Option<SignedApplicationCut> {
        match self {
            Self::Draining { .. } => None,
            Self::Parked { cut, .. } | Self::Starting { cut, .. } | Self::Refencing { cut, .. } | Self::Assigned { cut, .. } => Some(cut),
        }
    }

    pub(super) fn is_unassigned(self) -> bool {
        !matches!(self, Self::Assigned { .. })
    }

    fn selected_wake(self) -> Option<HostedWakeOrder> {
        match self {
            Self::Draining { selected_wake, .. } | Self::Parked { selected_wake, .. } => selected_wake,
            Self::Starting { wake, .. } | Self::Refencing { wake, .. } | Self::Assigned { wake, .. } => Some(wake),
        }
    }
}

impl HostedParkOrder {
    fn next_epoch(self) -> Result<u64> {
        if self.operation_id.is_nil() || self.cell.is_nil() { return Err(conflict()); }
        self.serving_epoch.checked_add(1).ok_or_else(conflict)
    }
}

impl State {
    pub(super) fn serving_cell(&self) -> Option<Uuid> {
        match self.placement {
            Some(Placement::Assigned { wake, .. }) => Some(wake.cell),
            Some(Placement::Draining { .. } | Placement::Parked { .. } | Placement::Starting { .. } | Placement::Refencing { .. }) => None,
            None => self.custody_cell(),
        }
    }

    pub(super) fn serving_epoch(&self) -> u64 {
        match self.placement {
            Some(Placement::Assigned { wake, .. }) => wake.park.serving_epoch + 1,
            _ => 0,
        }
    }

    pub(super) fn starting_wake(&self) -> Option<HostedWakeOrder> {
        match self.placement {
            Some(Placement::Starting { wake, .. }) => Some(wake),
            _ => None,
        }
    }

    pub(super) fn serving_operation(&self) -> Option<Uuid> {
        match self.placement {
            Some(Placement::Assigned { wake, .. }) => Some(wake.operation_id),
            _ => None,
        }
    }

    pub(super) fn placement_is_unassigned(&self) -> bool {
        self.placement.is_some_and(Placement::is_unassigned)
    }

    fn matches_park(&self, order: HostedParkOrder) -> bool {
        self.binding == order.binding && self.serving_cell() == Some(order.cell)
            && self.serving_epoch() == order.serving_epoch && !self.grants_closed
            && self.recovery.is_none() && self.retirement.is_none() && self.ranked.is_none()
            && self.funded_placement.is_none() && self.funding_plan.is_none()
    }

    pub(super) fn valid_placement(&self) -> bool {
        if self.regional_seal_epoch.is_some_and(|epoch| {
            epoch == Epoch(0) || self.placement.and_then(Placement::cut).is_none()
        }) {
            return false;
        }
        if self.source_grant_drain.as_ref().is_some_and(|drain| !drain.census.valid()
            || self.placement.is_none_or(|placement| placement.park() != drain.park))
        {
            return false;
        }
        if self.prepared_wake.is_some_and(|wake| {
            !self.matches_park(wake.park) || wake.cell.is_nil() || wake.operation_id.is_nil() || wake.cell == wake.park.cell
        }) {
            return false;
        }
        let Some(placement) = self.placement else { return true; };
        let park = placement.park();
        if park.binding != self.binding || park.next_epoch().is_err() || self.current_durability().is_none() {
            return false;
        }
        if placement.selected_wake().is_some_and(|wake| wake.park != park || wake.cell.is_nil() || wake.operation_id.is_nil()) {
            return false;
        }
        if self.placement_is_unassigned() && (self.grants_closed || self.recovery.is_some() || self.retirement.is_some()) {
            return false;
        }
        let Some(floor) = self.floor.as_ref().map(|floor| floor.source) else { return false; };
        placement.cut().is_none_or(|cut| cut.valid() && cut.journal == floor.journal && cut.stream == floor.stream
            && (cut.through != floor.through || cut.root == floor.root))
            && match placement {
                Placement::Assigned { first_writer_epoch, .. } => first_writer_epoch.is_none_or(|writer| {
                    self.regional_seal_epoch.and_then(|seal| seal.0.checked_add(1)) == Some(writer.0)
                }),
                Placement::Parked { cut, .. } => cut.through >= floor.through,
                Placement::Starting { cut, .. } => self.regional_seal_epoch.is_some() && cut.through >= floor.through,
                Placement::Refencing { cut, fence_epoch, .. } => cut.through >= floor.through &&
                    self.regional_seal_epoch.is_some_and(|prior| fence_epoch.is_none_or(|epoch| {
                        prior.0.checked_add(1).is_some_and(|claim| epoch.0 > claim)
                    })),
                Placement::Draining { seal_epoch, grant_expiry, .. } =>
                    seal_epoch.is_none_or(|epoch| epoch != Epoch(0)) && grant_expiry.is_none_or(clock::GrantExpiry::valid),
            }
    }
}

impl ActivationAuthority {
    /// Records a census read after the source fenced its exact Directory slot.
    /// Later reads can only account for members of that original census.
    pub async fn record_source_grants(
        &self, name: &str, installation: Uuid, org: &str, order: HostedParkOrder, remaining: Vec<Uuid>,
    ) -> Result<()> {
        if self.serving_cell != Some(order.cell) { return Err(conflict()); }
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(installation, org)?;
            if !matches!(state.placement, Some(Placement::Draining {
                park, seal_epoch: None, selected_wake: Some(_), ..
            }) if park == order) {
                return Err(conflict());
            }
            let prior = state.source_grant_drain.as_ref();
            if prior.is_some_and(|prior| prior.park != order) { return Err(conflict()); }
            let census = GrantCensus::observe(prior.map(|prior| &prior.census), remaining.clone())?;
            if prior.is_some_and(|prior| prior.census == census) { return Ok(None); }
            let mut next = state.clone();
            next.source_grant_drain = Some(SourceGrantDrain { park: order, census });
            Ok(Some(next))
        }).await?;
        let census = &state.source_grant_drain.as_ref().ok_or_else(corrupt)?.census;
        tracing::info!(database = name, park_operation = %order.operation_id,
            enrolled = census.cohort.len(), remaining = census.remaining.len(), "Regional source cohort recorded");
        Ok(())
    }

    pub async fn source_grants_closing(&self, name: &str, installation: Uuid, org: &str, order: HostedParkOrder) -> Result<bool> {
        Ok(self.serving_cell == Some(order.cell) &&
            self.hosted_park_state(name, installation, org).await?.is_some_and(|park| {
                park.order == order && park.closing && park.through.is_none() && park.selected_wake.is_some()
            }))
    }

    pub async fn hosted_park_state(&self, name: &str, installation: Uuid, org: &str) -> Result<Option<HostedParkState>> {
        let (head, record) = self.read_record(name).await?;
        let Some((state, bytes)) = record else { return Ok(None); };
        state.hosted_reservation(installation, org)?;
        let mut park = match state.placement {
            Some(Placement::Draining { park, selected_wake, .. }) => HostedParkState { order: park, closing: true, through: None, selected_wake },
            Some(Placement::Parked { park, cut, selected_wake }) => HostedParkState { order: park, closing: true, through: Some(cut.through), selected_wake },
            Some(Placement::Starting { wake, cut } | Placement::Refencing { wake, cut, .. }) =>
                HostedParkState { order: wake.park, closing: true, through: Some(cut.through), selected_wake: Some(wake) },
            _ => {
                let Some(wake) = state.prepared_wake else { return Ok(None); };
                HostedParkState { order: wake.park, closing: false, through: None, selected_wake: Some(wake) }
            }
        };
        if park.through.is_some() {
            let (order, cut) = self.recorded_hosted_park(name, park.order.operation_id, head).await?.ok_or_else(corrupt)?;
            if order != park.order { return Err(corrupt()); }
            park.through = Some(cut.through);
        }
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        Ok(Some(park))
    }

    fn require_placement_media(
        &self, state: &State, installation: Uuid, org: &str, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<HostedReservation> {
        let reservation = state.hosted_reservation(installation, org)?.clone();
        if state.current_durability() != Some(media) || state.selected_application(journal.anchor())?.is_none() {
            return Err(conflict());
        }
        Ok(reservation)
    }

    pub async fn hosted_move_source(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<Option<(HostedReservation, ServingApplication)>> {
        self.require_wake_cell(order)?;
        order.park.next_epoch()?;
        if order.cell == order.park.cell { return Err(conflict()); }
        let (head, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let reservation = self.require_placement_media(&state, installation, org, journal, media)?;
        if self.indexed_predecessor_retirement(name, order.cell, head).await?.is_some() {
            return Err(conflict());
        }
        match state.placement {
            Some(placement) if placement.is_unassigned() && placement.park() == order.park => {
                if placement.selected_wake().is_some_and(|selected| selected != order) { return Err(conflict()); }
                return Ok(None);
            }
            Some(Placement::Assigned { wake, .. }) if wake == order => return Ok(None),
            _ => (),
        }
        self.prepare_hosted_wake(name, installation, org, order, journal, media).await?;
        let application = state.selected_application(journal.anchor())?.ok_or_else(corrupt)?;
        Ok(Some((reservation, application)))
    }

    /// Verifies whether the exact destination command can still run, including after a crash.
    pub async fn hosted_move_pending(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal,
        media: HostedDurability,
    ) -> Result<bool> {
        self.require_wake_cell(order)?;
        order.park.next_epoch()?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        state.hosted_reservation(installation, org)?;
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        if state.binding != order.park.binding || self.indexed_predecessor_retirement(name, order.cell, head).await?.is_some() {
            return Ok(false);
        }
        self.require_placement_media(&state, installation, org, journal, media)?;
        if let Some(placement) = state.placement.filter(|placement| placement.park() == order.park) {
            return Ok(placement.is_unassigned() &&
                placement.selected_wake().map_or(order.attempt == NonZeroU64::MIN, |selected| selected == order));
        }
        Ok(state.matches_park(order.park)
            && state.prepared_wake.map_or(order.attempt == NonZeroU64::MIN, |selected| selected == order))
    }

    pub(super) async fn prepare_hosted_wake(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal,
        media: HostedDurability,
    ) -> Result<()> {
        self.access.require_operator()?;
        self.require_wake_cell(order)?;
        order.park.next_epoch()?;
        let read = TransitionRead::Predecessor { cell: order.cell, publication: None };
        self.change_with_preparation(name, read, |state, retirement| {
            let state = state.ok_or_else(unavailable)?;
            self.require_placement_media(state, installation, org, journal, media)?;
            if retirement.is_some() || !state.matches_park(order.park) || order.cell == order.park.cell {
                return Err(conflict());
            }
            if state.prepared_wake == Some(order) { return Ok(None); }
            if state.prepared_wake.is_some() || order.attempt != NonZeroU64::MIN { return Err(conflict()); }
            let mut next = state.clone();
            next.prepared_wake = Some(order);
            Ok(Some(next))
        }, |_| Ok(None)).await?;
        Ok(())
    }

    pub async fn park_hosted(
        &self, name: &str, installation: Uuid, org: &str, order: HostedParkOrder, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<SignedApplicationCut> {
        self.park_hosted_at(name, installation, org, order, journal, media, None, pending()).await
    }

    // The source operator updates the signed census while the destination can
    // independently observe it or finish using grant expiry.
    pub async fn park_hosted_with_source_release(
        &self, name: &str, installation: Uuid, org: &str, order: HostedParkOrder, journal: &StreamJournal,
        media: HostedDurability, released: impl Future<Output = ()>,
    ) -> Result<SignedApplicationCut> {
        if self.serving_cell != Some(order.cell) { return Err(conflict()); }
        self.park_hosted_at(name, installation, org, order, journal, media, None, released).await
    }

    pub async fn park_hosted_for_move(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<SignedApplicationCut> {
        self.require_wake_cell(order)?;
        self.park_hosted_at(name, installation, org, order.park, journal, media, Some(order), pending()).await
    }

    async fn park_hosted_at(
        &self, name: &str, installation: Uuid, org: &str, order: HostedParkOrder, journal: &StreamJournal,
        media: HostedDurability, selected_wake: Option<HostedWakeOrder>, released: impl Future<Output = ()>,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        order.next_epoch()?;
        let check = |state: &State| self.require_placement_media(state, installation, org, journal, media).map(drop);
        let (head, observed) = self.read(name).await?;
        let observed = observed.ok_or_else(unavailable)?;
        check(&observed)?;
        observed.require(order.binding)?;
        if let Some((park, cut)) = self.recorded_hosted_park(name, order.operation_id, head).await? {
            return (park == order).then_some(cut).ok_or_else(conflict);
        }
        if !observed.matches_park(order) && observed.placement.is_none_or(|placement| placement.park() != order) {
            return Err(conflict());
        }
        let floor = match &observed.floor {
            Some(floor) => floor.clone(),
            None => {
                let anchor = observed.signed_installation_anchor().ok_or_else(corrupt)?;
                let proof = journal.cut(anchor.stream, anchor.position).await.map_err(journal_error)?;
                let cut = SignedApplicationCut::verify(&proof, ApplicationStream { stream: anchor.stream, anchor: journal.anchor() })?;
                if cut.through != anchor.position || !anchor.is_in(cut) { return Err(conflict()); }
                rtdb_lineage::SignedLineageFloor {
                    authority: self.identity(), database: name.to_owned(), binding: order.binding, source: cut,
                }
            }
        };
        let read = selected_wake.map_or(TransitionRead::None, |wake| TransitionRead::Predecessor { cell: wake.cell, publication: None });
        let close_started = tokio::time::Instant::now();
        let mut state = self.change_with_preparation(name, read, |state, retirement| {
            let state = state.ok_or_else(unavailable)?;
            if retirement.is_some() { return Err(conflict()); }
            check(state)?;
            if state.placement.is_some_and(|placement| placement.park() == order) { return Ok(None); }
            if !state.matches_park(order) || state.prepared_wake != selected_wake { return Err(conflict()); }
            let mut next = state.clone();
            if next.floor.is_none() { next.floor = Some(floor.clone()); }
            next.prepared_wake = None;
            next.source_grant_drain = None;
            next.regional_seal_epoch = None;
            next.placement = Some(Placement::Draining { park: order, seal_epoch: None, selected_wake, grant_expiry: None });
            Ok(Some(next))
        }, |_| Ok(None)).await?;
        tracing::info!(database = name, park_operation = %order.operation_id,
            close_elapsed_ms = close_started.elapsed().as_millis() as u64, "Regional source grants closed");
        let local_closure = (self.clock)();
        if matches!(state.placement, Some(Placement::Draining { park, seal_epoch: None, grant_expiry: None, .. }) if park == order)
            && !state.source_grants_released(order)
            && let Some(expiry) = self.grant_expiry_after_closure(name).await
        {
            state = self.change(name, |current| {
                let current = current.ok_or_else(unavailable)?;
                let Some(Placement::Draining { park, seal_epoch: None, selected_wake, grant_expiry: None }) = current.placement
                else { return Ok(None); };
                if park != order || current.source_grants_released(order) { return Ok(None); }
                let mut next = current.clone();
                next.placement = Some(Placement::Draining {
                    park, seal_epoch: None, selected_wake, grant_expiry: Some(expiry),
                });
                Ok(Some(next))
            }).await?;
        }
        tokio::pin!(released);

        for _ in 0..super::ATTEMPTS {
            let Some(Placement::Draining { park, seal_epoch, selected_wake, grant_expiry }) = state.placement else {
                return state.placement.and_then(Placement::cut).ok_or_else(corrupt);
            };
            if park != order { return Err(conflict()); }
            let floor = state.floor.as_ref().ok_or_else(corrupt)?.source;
            let application = ApplicationStream { stream: floor.stream, anchor: journal.anchor() };
            let seal_epoch = match seal_epoch {
                Some(epoch) => epoch,
                None => {
                    let drain_started = tokio::time::Instant::now();
                    let (reason, evidence) = if state.source_grants_released(order) {
                        ("source_release", "signed_census")
                    } else { tokio::select! {
                        result = self.wait_for_grant_expiry(name, local_closure, grant_expiry) => ("expiry", result?),
                        () = &mut released, if selected_wake.is_some() => {
                            let (_, refreshed) = self.read(name).await?;
                            refreshed.filter(|state| state.source_grants_released(order)).ok_or_else(conflict)?;
                            ("source_release", "signed_census")
                        }
                        advanced = self.observe_placement_seal(name, order), if selected_wake.is_some() => {
                            state = advanced?;
                            continue;
                        }
                    }};
                    tracing::info!(database = name, park_operation = %order.operation_id,
                        drain_elapsed_ms = drain_started.elapsed().as_millis() as u64, reason, evidence, "Regional source grants drained");
                    verify_cut(journal, application, floor).await?;
                    let current = journal.verified_writer_epoch(floor.stream).await.map_err(journal_error)?;
                    state = self.choose_placement_seal(name, order, None, current).await?;
                    continue;
                }
            };

            let seal_started = tokio::time::Instant::now();
            let head = match journal.seal(floor.stream, seal_epoch).await {
                Ok(head) => head,
                Err(JournalError::Fenced { current }) if current >= seal_epoch => {
                    state = self.choose_placement_seal(name, order, Some(seal_epoch), current).await?;
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            };
            if head < floor.through { return Err(conflict()); }
            let sealed = journal.cut(floor.stream, head).await.map_err(journal_error)?;
            let cut = SignedApplicationCut::verify(&sealed, application)?;
            let completed = self.change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                check(state)?;
                let placement = state.placement.filter(|placement| placement.park() == order).ok_or_else(conflict)?;
                if placement.cut().is_some() { return Ok(None); }
                if !matches!(placement, Placement::Draining { park, seal_epoch: Some(epoch), selected_wake: wake, .. }
                    if park == order && epoch == seal_epoch && wake == selected_wake) {
                    return Err(conflict());
                }
                let mut next = state.clone();
                next.placement = Some(Placement::Parked { park: order, cut, selected_wake });
                next.regional_seal_epoch = Some(seal_epoch);
                Ok(Some(next))
            }).await?;
            let cut = completed.placement.and_then(Placement::cut).ok_or_else(corrupt)?;
            tracing::info!(database = name, park_operation = %order.operation_id, through = cut.through.0,
                seal_elapsed_ms = seal_started.elapsed().as_millis() as u64, "Regional source cut certified");
            return Ok(cut);
        }
        Err(unavailable())
    }

    async fn observe_placement_seal(&self, name: &str, order: HostedParkOrder) -> Result<State> {
        loop {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let Ok((head, Some((state, bytes)))) = self.read_record(name).await else { continue; };
            match state.placement {
                Some(Placement::Draining { park, seal_epoch: None, .. }) if park == order && !state.source_grants_released(order) => (),
                Some(placement) if placement.park() == order => {
                    if self.control_proof(name, self.control_stream(name)?, head, &bytes).await.is_ok() {
                        return Ok(state);
                    }
                }
                _ => return Err(conflict()),
            }
        }
    }

    async fn choose_placement_seal(
        &self, name: &str, order: HostedParkOrder, previous: Option<Epoch>, observed: Epoch,
    ) -> Result<State> {
        let epoch = Epoch(observed.0.checked_add(1).ok_or_else(conflict)?);
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let placement = state.placement.filter(|placement| placement.park() == order).ok_or_else(conflict)?;
            // A retry can only reuse a chosen epoch or replace an explicitly fenced one.
            let Placement::Draining { seal_epoch, selected_wake, grant_expiry, .. } = placement else { return Ok(None); };
            if seal_epoch != previous { return Ok(None); }
            let mut next = state.clone();
            next.placement = Some(Placement::Draining { park: order, seal_epoch: Some(epoch), selected_wake, grant_expiry });
            Ok(Some(next))
        }).await
    }

    pub async fn hosted_wake_source(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<(HostedReservation, SignedApplicationCut)> {
        self.require_wake_cell(order)?;
        let (mut head, state) = self.read(name).await?;
        let mut state = state.ok_or_else(unavailable)?;
        if matches!(state.placement, Some(Placement::Refencing { wake, .. }) if wake == order) {
            self.require_placement_media(&state, installation, org, journal, media)?;
            self.finish_wake_refence(name, order, journal).await?;
            let (after, updated) = self.read(name).await?;
            head = after;
            state = updated.ok_or_else(unavailable)?;
        }
        let reservation = self.require_placement_media(&state, installation, org, journal, media)?;
        if self.indexed_predecessor_retirement(name, order.cell, head).await?.is_some() {
            return Err(conflict());
        }
        let cut = wake_cut(&state, order)?;
        verify_cut(journal, ApplicationStream { stream: cut.stream, anchor: journal.anchor() }, cut).await?;
        Ok((reservation, cut))
    }

    #[cfg(test)]
    pub async fn wake_hosted(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, journal: &StreamJournal, media: HostedDurability,
    ) -> Result<u64> {
        let (_, expected_cut) = self.hosted_wake_source(name, installation, org, order, journal, media).await?;
        let read = TransitionRead::Predecessor { cell: order.cell, publication: None };
        let next = self.change_with_preparation(name, read, |state, retirement| {
            let state = state.ok_or_else(unavailable)?;
            if retirement.is_some() { return Err(conflict()); }
            self.require_placement_media(state, installation, org, journal, media)?;
            if wake_cut(state, order)? != expected_cut { return Err(conflict()); }
            let assigned = Placement::Assigned { wake: order, cut: expected_cut, first_writer_epoch: None };
            if matches!(state.placement, Some(Placement::Assigned { wake, .. }) if wake == order) { return Ok(None); }
            let mut next = state.clone();
            next.placement = Some(assigned);
            Ok(Some(next))
        }, |_| Ok(None)).await?;
        Ok(next.serving_epoch())
    }

    pub async fn start_hosted_wake(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder,
        journal: &StreamJournal, media: HostedDurability,
    ) -> Result<bool> {
        let (_, expected_cut) = self.hosted_wake_source(name, installation, org, order, journal, media).await?;
        let read = TransitionRead::Predecessor { cell: order.cell, publication: None };
        let state = self.change_with_preparation(name, read, |state, retirement| {
            let state = state.ok_or_else(unavailable)?;
            if retirement.is_some() { return Err(conflict()); }
            self.require_placement_media(state, installation, org, journal, media)?;
            if wake_cut(state, order)? != expected_cut { return Err(conflict()); }
            if matches!(state.placement, Some(Placement::Starting { wake, .. } | Placement::Assigned { wake, .. }) if wake == order) {
                return Ok(None);
            }
            if state.regional_seal_epoch.is_none() { return Err(conflict()); }
            let mut next = state.clone();
            next.placement = Some(Placement::Starting { wake: order, cut: expected_cut });
            Ok(Some(next))
        }, |_| Ok(None)).await?;
        Ok(state.starting_wake() == Some(order))
    }

    pub async fn host_writer_starting(&self, name: &str, order: HostedWakeOrder) -> Result<bool> {
        self.require_wake_cell(order)?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.starting_wake() != Some(order) { return Ok(false); }
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        Ok(true)
    }

    pub async fn complete_hosted_wake(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder,
        journal: &StreamJournal, media: HostedDurability, writer_epoch: Epoch,
    ) -> Result<u64> {
        self.require_wake_cell(order)?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.require_placement_media(&state, installation, org, journal, media)?;
        if matches!(state.placement, Some(Placement::Assigned { wake, .. }) if wake == order) {
            return Ok(state.serving_epoch());
        }
        let cut = wake_cut(&state, order)?;
        let expected = state.regional_seal_epoch.and_then(|epoch| epoch.0.checked_add(1)).map(Epoch);
        if state.starting_wake() != Some(order) || expected != Some(writer_epoch)
            || journal.verified_writer_epoch(cut.stream).await.map_err(journal_error)? != writer_epoch
        {
            return Err(conflict());
        }
        let head = journal.head(cut.stream).await.map_err(journal_error)?;
        if head <= cut.through { return Err(conflict()); }
        let leaf = journal.inclusion(cut.stream, head, head).await.map_err(journal_error)?;
        let leaf = leaf.verify(journal.anchor()).map_err(|_| corrupt())?;
        if leaf.stream != cut.stream || leaf.at != head || leaf.writer_epoch != writer_epoch {
            return Err(conflict());
        }
        let next = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            self.require_placement_media(state, installation, org, journal, media)?;
            let assigned = Placement::Assigned { wake: order, cut, first_writer_epoch: Some(writer_epoch) };
            if state.placement == Some(assigned) { return Ok(None); }
            if state.placement != Some(Placement::Starting { wake: order, cut })
                || state.regional_seal_epoch.and_then(|epoch| epoch.0.checked_add(1)) != Some(writer_epoch.0)
            {
                return Err(conflict());
            }
            let mut next = state.clone();
            next.placement = Some(assigned);
            Ok(Some(next))
        }).await?;
        Ok(next.serving_epoch())
    }

    pub async fn replace_hosted_wake(
        &self, name: &str, installation: Uuid, org: &str, replacement: HostedWakeReplacement,
        journal: &StreamJournal, media: HostedDurability,
    ) -> Result<()> {
        self.access.require_operator()?;
        let HostedWakeReplacement { previous, next } = replacement;
        self.require_wake_cell(next)?;
        if previous.park != next.park || previous.cell == next.cell || previous.operation_id == next.operation_id
            || previous.attempt.get().checked_add(1) != Some(next.attempt.get())
        {
            return Err(conflict());
        }
        let read = TransitionRead::Predecessor { cell: next.cell, publication: None };
        let state = self.change_with_preparation(name, read, |state, retirement| {
            let state = state.ok_or_else(unavailable)?;
            self.require_placement_media(state, installation, org, journal, media)?;
            if retirement.is_some() { return Err(conflict()); }
            if state.matches_park(next.park) && next.cell != next.park.cell {
                if state.prepared_wake == Some(next) { return Ok(None); }
                let first_unprepared = state.prepared_wake.is_none() && previous.attempt == NonZeroU64::MIN;
                if state.prepared_wake != Some(previous) && !first_unprepared { return Err(conflict()); }
                let mut state = state.clone();
                state.prepared_wake = Some(next);
                return Ok(Some(state));
            }
            match state.placement {
                Some(Placement::Parked { park, selected_wake: Some(selected), .. })
                    if park == next.park && selected == next => Ok(None),
                Some(Placement::Assigned { wake, .. }) if wake == next => Ok(None),
                Some(Placement::Starting { wake, .. } | Placement::Refencing { wake, .. }) if wake == next => Ok(None),
                Some(Placement::Starting { wake, cut }) if wake == previous => {
                    let mut state = state.clone();
                    state.placement = Some(Placement::Refencing { wake: next, cut, fence_epoch: None, wait_for_writer: false });
                    Ok(Some(state))
                }
                Some(Placement::Refencing { wake, cut, fence_epoch, wait_for_writer }) if wake == previous => {
                    let mut state = state.clone();
                    state.placement = Some(Placement::Refencing { wake: next, cut, fence_epoch, wait_for_writer });
                    Ok(Some(state))
                }
                Some(Placement::Parked { park, cut, selected_wake: Some(selected) })
                    if park == next.park && selected == previous => {
                    let mut state = state.clone();
                    state.placement = Some(Placement::Parked { park, cut, selected_wake: Some(next) });
                    Ok(Some(state))
                }
                _ => Err(conflict()),
            }
        }, |_| Ok(None)).await?;
        if matches!(state.placement, Some(Placement::Refencing { .. })) {
            self.finish_wake_refence(name, next, journal).await?;
        }
        Ok(())
    }

    pub async fn retry_starting_wake(
        &self, name: &str, installation: Uuid, org: &str, wake: HostedWakeOrder,
        journal: &StreamJournal, media: HostedDurability,
    ) -> Result<()> {
        self.require_wake_cell(wake)?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            self.require_placement_media(state, installation, org, journal, media)?;
            match state.placement {
                Some(Placement::Starting { wake: current, cut }) if current == wake => {
                    let mut next = state.clone();
                    next.placement = Some(Placement::Refencing { wake, cut, fence_epoch: None, wait_for_writer: true });
                    Ok(Some(next))
                }
                Some(Placement::Refencing { wake: current, .. }) if current == wake => Ok(None),
                _ => Err(conflict()),
            }
        }).await?;
        self.finish_wake_refence(name, wake, journal).await
    }

    async fn finish_wake_refence(&self, name: &str, wake: HostedWakeOrder, journal: &StreamJournal) -> Result<()> {
        const WRITER_WINDOW: Duration = Duration::from_micros(
            super::HOSTED_WRITER_LEASE_MICROS as u64 + super::HOSTED_WRITER_DRIFT_MICROS as u64,
        );
        for _ in 0..super::ATTEMPTS {
            let (_, state) = self.read(name).await?;
            let state = state.ok_or_else(unavailable)?;
            let Some(placement @ Placement::Refencing { wake: selected, cut, fence_epoch, wait_for_writer }) = state.placement else {
                return wake_cut(&state, wake).map(drop);
            };
            if selected != wake { return Err(conflict()); }
            let Some(epoch) = fence_epoch else {
                let previous_claim = state.regional_seal_epoch.and_then(|epoch| epoch.0.checked_add(1)).ok_or_else(corrupt)?;
                let observed = journal.verified_writer_epoch(cut.stream).await.map_err(journal_error)?.0;
                if wait_for_writer || observed > previous_claim {
                    let head = journal.head(cut.stream).await.map_err(journal_error)?;
                    clock::wait_out(self.clock.as_ref(), WRITER_WINDOW).await?;
                    if journal.verified_writer_epoch(cut.stream).await.map_err(journal_error)?.0 != observed ||
                        journal.head(cut.stream).await.map_err(journal_error)? != head {
                        return Err(unavailable());
                    }
                }
                let epoch = Epoch(previous_claim.max(observed).checked_add(1).ok_or_else(conflict)?);
                self.change(name, |state| {
                    let state = state.ok_or_else(unavailable)?;
                    if state.placement != Some(placement) { return Ok(None); }
                    let mut next = state.clone();
                    next.placement = Some(Placement::Refencing { wake, cut, fence_epoch: Some(epoch), wait_for_writer });
                    Ok(Some(next))
                }).await?;
                continue;
            };
            let head = match journal.seal(cut.stream, epoch).await {
                Ok(head) => head,
                Err(JournalError::Fenced { current }) if current >= epoch => {
                    self.change(name, |state| {
                        let state = state.ok_or_else(unavailable)?;
                        if state.placement != Some(placement) { return Ok(None); }
                        let mut next = state.clone();
                        next.placement = Some(Placement::Refencing { wake, cut, fence_epoch: None, wait_for_writer: true });
                        Ok(Some(next))
                    }).await?;
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            };
            if head < cut.through { return Err(conflict()); }
            let proof = journal.cut(cut.stream, head).await.map_err(journal_error)?;
            let cut = SignedApplicationCut::verify(&proof, ApplicationStream { stream: cut.stream, anchor: journal.anchor() })?;
            self.change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if state.placement != Some(placement) { return Ok(None); }
                let mut next = state.clone();
                next.regional_seal_epoch = Some(epoch);
                next.placement = Some(Placement::Parked { park: wake.park, cut, selected_wake: Some(wake) });
                Ok(Some(next))
            }).await?;
        }
        Err(unavailable())
    }

    pub async fn hosted_wake_excluded(
        &self, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder,
    ) -> Result<Option<NonZeroU64>> {
        self.require_wake_cell(order)?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        let reservation = state.hosted_reservation(installation, org)?;
        let excluded = state.prepared_wake.is_some_and(|selected| selected.park == order.park && selected.attempt > order.attempt)
            || match state.placement {
            Some(Placement::Parked { park, selected_wake: Some(selected), .. }) => {
                park == order.park && selected.attempt > order.attempt
            }
            Some(Placement::Starting { wake, .. } | Placement::Assigned { wake, .. }) => {
                (wake.park == order.park && wake != order)
                    || (wake.park.binding == order.park.binding && state.serving_epoch() > order.park.next_epoch()?)
            }
            _ => false,
            };
        if excluded { self.control_proof(name, self.control_stream(name)?, head, &bytes).await?; }
        Ok(excluded.then_some(reservation.attempt))
    }

    fn require_wake_cell(&self, order: HostedWakeOrder) -> Result<()> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        if cell != order.cell || order.operation_id.is_nil() { return Err(conflict()); }
        Ok(())
    }
}

fn wake_cut(state: &State, order: HostedWakeOrder) -> Result<SignedApplicationCut> {
    match state.placement {
        Some(Placement::Parked { park, cut, selected_wake })
            if park == order.park && selected_wake.map_or(order.attempt == NonZeroU64::MIN, |selected| selected == order) => Ok(cut),
        Some(Placement::Starting { wake, cut } | Placement::Assigned { wake, cut, .. }) if wake == order && !state.grants_closed => Ok(cut),
        _ => Err(conflict()),
    }
}

async fn verify_cut(journal: &StreamJournal, application: ApplicationStream<'_>, expected: SignedApplicationCut) -> Result<()> {
    let cut = journal.cut(expected.stream, expected.through).await.map_err(journal_error)?;
    if SignedApplicationCut::verify(&cut, application)? != expected { return Err(conflict()); }
    Ok(())
}
