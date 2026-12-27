//! Admission, pool routing and no-wake reads of one member of a fork family.

use logkeeper_contract::Head;
use rtdb_database::serving::MemberHistory;
use rtdb_log::{DatabaseLog, FreshCut, FreshProbe, log_error};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use {rtdb_value::error::{Code, Kind, UnsupportedKind}, rtdb_domain::scope::ProtectedRowUnreadable};

use rtdb_cell_registers::standing::Standing;
use super::*;
use super::family_step::{Evidence, Prefix, ReadBy, Rest, member_gate, read_by};
use crate::cut_views::{CutView, HeadSelector};

const CROSS_POOL: Code = Code::new(
    "typed.family-member.cross-pool",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

pub enum FamilyMember {
    Hot,
    /// A parked or ended member, read through one cut view held for the answer.
    Dormant(CutView),
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "A family member has no settled readable head",
    )
}

impl PoolReads {
    pub fn member_history(&self, member: DatabaseId) -> MemberHistory {
        MemberHistory::new(self.log.database(member.uuid()))
    }

    pub async fn member_read_skew(
        &self,
        member: DatabaseId,
    ) -> Result<Option<std::time::Duration>> {
        self.opener.member_read_skew(member.uuid()).await
    }

    /// The current route of a fixed logical member.
    pub async fn family_member_pool(&self, member: DatabaseId) -> Result<Pool> {
        let route = self.registers.control_records().read_route(&self.cell, Db(member.uuid())).await?;
        Ok(route.map_or_else(|| self.pool.clone(), |route| route.value.pool))
    }

    async fn family_head(
        &self,
        member: DatabaseId,
    ) -> Result<(DatabaseLog, logkeeper_contract::Versioned<Head>)> {
        let db = Db(member.uuid());
        let records = self.registers.control_records();
        let cross_pool =
            || Anomaly::from_code(CROSS_POOL, "A family member belongs to another pool");
        let local = records.read_route(&self.cell, db).await?.map(|route| route.value.pool == self.pool);
        if !member_gate(Evidence::Route(local)) {
            return Err(cross_pool());
        }
        let log = self.log.database(member.uuid());
        let head = log.head().await.map_err(log_error)?;
        log.check_head(&head.value).map_err(log_error)?;
        if !log.holds_pool(&head) {
            return Err(cross_pool());
        }
        Standing::read_live(&log, &head).await?.require_unquarantined(db)?;
        Ok((log, head))
    }

    /// Check the same tenant admission as a direct read by name. The audience and the coverage are judged before the disposal,
    /// the route and the head are read, so a caller who may not read the member hears one refusal wherever it stands.
    pub async fn admit_family_member(
        &self,
        member: DatabaseId,
        account: Option<rtdb_domain::tenant::TenantMember<'_>>,
        coverage: &rtdb_trust::capability::Coverage,
    ) -> Result<()> {
        let binding = self.registers.control_records().binding(&self.cell, Db(member.uuid())).await?;
        let covered = binding.filter(|binding| binding.access.admits(account)).map(|binding| {
            reaches(coverage, member, &rtdb_log::feed_key::at_birth(&binding.birth.feed_key, member.uuid()))
        });
        let audience = member_gate(Evidence::Coverage(covered));
        if !audience {
            return Err(ProtectedRowUnreadable.into());
        }
        if CollectionRecords::new(self.opener.store().as_ref()).disposal_admitted(member.uuid()).await? {
            return Err(ProtectedRowUnreadable.into());
        }
        self.family_head(member).await?;
        if !self.attachment_access(Db(member.uuid())).await?.admits(account) {
            return Err(ProtectedRowUnreadable.into());
        }
        Ok(())
    }

    /// Inspect the local pool's head and, if it has no writer, open a cut view of its recorded or ended prefix.
    pub async fn family_member(&self, member: DatabaseId) -> Result<FamilyMember> {
        let (log, head) = self.family_head(member).await?;
        let rest = match &head.value {
            Head::Open { .. } => Rest::Awake,
            Head::Sealed { cut, .. } => Rest::Parked {
                recorded: cut.through.0,
                answered: match FreshProbe::new(log).cut().await? {
                    FreshCut::Cold { through, .. } => Some(through.0),
                    FreshCut::Hot { .. } => None,
                },
            },
            Head::Ended { .. } => Rest::Ended,
        };
        let selector = match read_by(rest) {
            ReadBy::Writer => return Ok(FamilyMember::Hot),
            ReadBy::Nobody => return Err(incomplete()),
            ReadBy::Prefix(Prefix::Ended) => HeadSelector::Ended(head),
            ReadBy::Prefix(Prefix::Recorded) => HeadSelector::Recorded(head),
        };
        Ok(FamilyMember::Dormant(self.views.open_cut_view(member, selector).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absent_route_can_reach_the_head_but_absent_coverage_cannot() {
        assert!(member_gate(Evidence::Route(None)));
        assert!(!member_gate(Evidence::Coverage(None)));
        for allowed in [true, false] {
            assert_eq!(member_gate(Evidence::Route(Some(allowed))), allowed);
            assert_eq!(member_gate(Evidence::Coverage(Some(allowed))), allowed);
        }
    }

    #[test]
    fn only_a_confirmed_parked_prefix_opens_a_recorded_view() {
        assert_eq!(read_by(Rest::Ended), ReadBy::Prefix(Prefix::Ended));
        assert_eq!(read_by(Rest::Awake), ReadBy::Writer);
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: Some(7) }), ReadBy::Prefix(Prefix::Recorded));
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: Some(8) }), ReadBy::Nobody);
        assert_eq!(read_by(Rest::Parked { recorded: 7, answered: None }), ReadBy::Nobody);
    }
}
