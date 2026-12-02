use rtdb_db::InstalledBackup;
use rtdb_lineage::{SignedApplicationCut, SignedInstallationAnchor};
use rtdb_stream_journal::StreamJournal;
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ActivationAuthority, Binding, HostedDurability, HostedPreparation, HostedReservation, State, conflict, unavailable};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct AliasArchivePlan {
    pub(in crate::multi) operation: Uuid,
    pub(in crate::multi) source: SignedApplicationCut,
    pub(in crate::multi) manifest: [u8; 32],
}

impl AliasArchivePlan {
    fn valid(self) -> bool {
        !self.operation.is_nil() && self.source.valid() && self.manifest != [0; 32]
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AliasArchive {
    pub(super) plan: AliasArchivePlan,
    pub(super) published: Option<SignedInstallationAnchor>,
}

impl AliasArchive {
    pub(super) fn valid_for(self, state: &State) -> bool {
        let Some(application) = state.initial_application() else { return false; };
        state.binding.revision == 1 && state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).is_some()
            && self.plan.valid() && self.plan.source.journal != application.journal
            && match self.published {
                Some(anchor) => anchor.valid() && state.floor.as_ref().is_some_and(|floor| anchor.is_in(floor.source)),
                None => state.grants_closed && state.floor.is_none() && state.funding_authority.is_none()
                    && state.recovery.is_none() && state.placement.is_none(),
            }
    }
}

impl ActivationAuthority {
    pub(in crate::multi) async fn check_alias_archive(
        &self, name: &str, reservation: &HostedReservation, plan: AliasArchivePlan,
    ) -> Result<Option<Binding>> {
        self.access.require_operator()?;
        let (_, observed) = self.read(name).await?;
        let Some(state) = observed else { return Ok(None); };
        self.require_hosted_installation(&state, reservation.installation)?;
        if state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()) != Some(reservation) {
            return Err(conflict());
        }
        let archive = state.alias_archive.filter(|archive| archive.plan == plan).ok_or_else(conflict)?;
        Ok(archive.published.map(|_| state.binding))
    }

    pub(in crate::multi) async fn prepare_alias_archive(
        &self, name: &str, reservation: HostedReservation, application: &StreamJournal,
        durability: HostedDurability, plan: AliasArchivePlan,
    ) -> Result<HostedPreparation> {
        if !plan.valid() || plan.source.journal == application.anchor().journal().0 || reservation.org.is_empty() {
            return Err(conflict());
        }
        self.prepare_hosted(name, reservation.installation, application, durability, Some(reservation), Some(plan)).await
    }

    pub(in crate::multi) async fn publish_alias_archive(
        &self, name: &str, expected: Binding, application: &StreamJournal, plan: AliasArchivePlan, installed: &InstalledBackup,
    ) -> Result<()> {
        self.access.require_operator()?;
        let (_, initial) = self.read(name).await?;
        let initial = initial.ok_or_else(unavailable)?;
        self.require_cell_binding(&initial, expected)?;
        let anchor = installed.signed_installation_anchor().ok_or_else(conflict)?;
        let scope = self.scope(name)?;
        if plan.source != installed.signed_source_cut() || plan.manifest != installed.manifest_sha256()
            || !anchor.valid() || expected.revision != 1 || installed.destination_basis().incarnation() != *expected.incarnation.as_bytes()
            || installed.activation_scope() != Some(scope) || installed.page_custody().is_some()
            || initial.alias_archive.is_none_or(|archive| archive.plan != plan)
            || initial.initial_application().is_none_or(|selected| !selected.matches(anchor.journal, anchor.stream))
        {
            return Err(conflict());
        }
        initial.initial_durability().ok_or_else(conflict)?.require_anchor(application.anchor())?;
        if initial.alias_archive.and_then(|archive| archive.published) == Some(anchor) { return Ok(()); }
        let floor = self.authenticated_floor(name, expected, application, anchor.stream, anchor.position).await?;
        if !anchor.is_in(floor.source) { return Err(conflict()); }
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            self.require_cell_binding(state, expected)?;
            let archive = state.alias_archive.filter(|archive| archive.plan == plan).ok_or_else(conflict)?;
            if archive.published == Some(anchor) { return Ok(None); }
            if archive.published.is_some() || !state.grants_closed || state.floor.is_some() || state.retirement.is_some() {
                return Err(conflict());
            }
            let mut next = state.clone();
            next.alias_archive = Some(AliasArchive { plan, published: Some(anchor) });
            next.floor = Some(floor.clone());
            next.grants_closed = false;
            Ok(Some(next))
        }).await.map(drop)
    }
}
