use std::{collections::BTreeSet, sync::Arc};

use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, position::WireBasis as Basis};
use rtdb_types::custody_release::{
    CustodyCarrierAuthority, CustodyGroupId, CustodyRelease, CustodyReleasePhase,
    CustodyReleaseRegistration, CustodyResponseAdmission, CustodyResponsePart, release_conflict,
};

use super::{Cut, FoldMeta, custody::Custody};

const MAX_LIVE_RELEASES: usize = 256;
impl Custody {
    pub fn promoted_registrations(
        &self, authority: CustodyCarrierAuthority, part: CustodyResponsePart,
        contributors: &BTreeSet<(CustodyGroupId, [u8; 32])>,
    ) -> Result<Vec<CustodyReleaseRegistration>> {
        contributors.iter().map(|&(group, occurrence)| {
            let record = self.live(group)?;
            record.releases.values().find_map(|release| {
                let registration = release.registration;
                (release.phase == CustodyReleasePhase::Promoted
                    && registration.authority == authority && registration.part == part
                    && registration.occurrence == occurrence).then_some(registration)
            }).ok_or_else(release_conflict)
        }).collect()
    }

    pub fn releases_drained(&self, group: CustodyGroupId) -> bool {
        self.groups
            .get(&group)
            .is_some_and(|group| group.revoked.is_some() && group.live_releases == 0)
    }
}

impl FoldMeta {
    pub fn check_custody_response_admission(&self, admission: &CustodyResponseAdmission) -> Result<()> {
        let first = admission.registrations.first().ok_or_else(release_conflict)?;
        if admission.registrations.len() > 512 || admission.frame_sha256 == [0; 32]
            || admission.read_proofs_sha256 == Some([0; 32])
            || admission.selected_basis.database_id() != first.authority.database_id
            || admission.selected_basis >= self.head.cut.basis
            || admission.registrations.windows(2).any(|pair| {
                (pair[0].group, pair[0].occurrence) >= (pair[1].group, pair[1].occurrence)
            })
        {
            return Err(release_conflict());
        }
        self.require_applied(admission.selected_basis)?;
        first.require_live_time(self.head.cut.system_time)?;
        for &registration in &admission.registrations {
            if registration.authority != first.authority || registration.part != first.part
                || registration.expires_at != first.expires_at
                || self.custody_release_phase(registration)? != Some(CustodyReleasePhase::Promoted)
            {
                return Err(release_conflict());
            }
            self.custody.live(registration.group)?;
        }
        Ok(())
    }

    pub fn check_custody_release_input(&self, registration: CustodyReleaseRegistration) -> Result<()> {
        self.custody.check_release_input(registration, self.head.cut.basis.database_id())
    }

    pub fn check_custody_carrier_receipt(
        &self, registration: CustodyReleaseRegistration, receipt: Basis, key: &[u8],
    ) -> Result<()> {
        self.custody.check_carrier_receipt(registration, receipt, key, self.head.cut.basis.database_id())
    }

    pub fn custody_release_phase(&self, registration: CustodyReleaseRegistration) -> Result<Option<CustodyReleasePhase>> {
        self.custody.release_phase(registration, self.head.cut.basis.database_id())
    }

    pub fn check_custody_release(&self, release: CustodyRelease, now: Timestamp) -> Result<bool> {
        self.custody.check_release(release, now, self.head.cut.basis.database_id())
    }
}

impl Custody {
    fn check_release_input(&self, registration: CustodyReleaseRegistration, database_id: [u8; 16]) -> Result<()> {
        let group = self
            .groups
            .get(&registration.group)
            .ok_or_else(release_conflict)?;
        let authority = registration.authority;
        let part = registration.part;
        if authority.database_id != database_id
            || authority.source_history == [0; 32]
            || authority.installation == [0; 16]
            || authority.registry == [0; 32]
            || authority.original_writer == [0; 32]
            || [
                part.transport_history,
                part.producer,
                part.consumer,
                part.response,
            ]
            .contains(&[0; 16])
            || part.ordinal.get() == u64::MAX
            || registration.expires_at.0 <= 0
            || registration.carrier_receipt_sha256 == [0; 32]
            || group
                .original
                .as_ref()
                .map(|original| original.commitment(registration.group))
                != Some(registration.original)
            || group.occurrence(registration.group, registration.occurrence).is_none()
        {
            return Err(release_conflict());
        }
        Ok(())
    }

    fn check_carrier_receipt(
        &self, registration: CustodyReleaseRegistration, receipt: Basis, key: &[u8], database_id: [u8; 16],
    ) -> Result<()> {
        self.check_release_input(registration, database_id)?;
        let occurrence = self.groups[&registration.group].occurrence(registration.group, registration.occurrence);
        if !occurrence.is_some_and(|occurrence| {
            occurrence.written == receipt && (occurrence.receipt_key.is_empty() || occurrence.receipt_key == key)
        }) {
            return Err(release_conflict());
        }
        Ok(())
    }

    fn release_phase(
        &self, registration: CustodyReleaseRegistration, database_id: [u8; 16],
    ) -> Result<Option<CustodyReleasePhase>> {
        self.check_release_input(registration, database_id)?;
        let record = &self.groups[&registration.group];
        match record.releases.get(&registration.attempt()) {
            Some(prior) if prior.registration == registration => Ok(Some(prior.phase)),
            Some(_) => Err(release_conflict()),
            None => Ok(None),
        }
    }

    fn check_release(&self, release: CustodyRelease, now: Timestamp, database_id: [u8; 16]) -> Result<bool> {
        use CustodyReleasePhase::*;

        let prior = self.release_phase(release.registration, database_id)?;
        let group = release.registration.group;
        if !release.phase.terminal() {
            self.live(group)?;
            release.registration.require_live_time(now)?;
        }
        match (prior, release.phase) {
            (None, Private) if self.groups[&group].live_releases < MAX_LIVE_RELEASES => Ok(true),
            (Some(Private), Promoted) | (None | Some(Private), Cancelled) => Ok(true),
            (None | Some(Private | Promoted), Disposed { evidence_sha256 })
                if evidence_sha256 != [0; 32] =>
            {
                Ok(true)
            }
            (Some(previous), next)
                if previous == next || previous == Promoted && next == Private =>
            {
                Ok(false)
            }
            _ => Err(release_conflict()),
        }
    }

    pub(super) fn apply_release(&mut self, release: CustodyRelease, head: Cut) -> Result<()> {
        if !self.check_release(release, head.system_time, head.basis.database_id())? {
            return Err(Anomaly::fault(
                "rtdb/custody-fold",
                "Resolved release must change its durable phase",
            ));
        }
        let group = Arc::make_mut(
            self.groups
                .get_mut(&release.registration.group)
                .expect("checked custody group"),
        );
        let previous = group
            .releases
            .insert(release.registration.attempt(), release);
        match (previous, release.phase) {
            (None, CustodyReleasePhase::Private) => group.live_releases += 1,
            (Some(prior), terminal) if !prior.phase.terminal() && terminal.terminal() => {
                group.live_releases -= 1
            }
            _ => (),
        }
        Ok(())
    }
}
