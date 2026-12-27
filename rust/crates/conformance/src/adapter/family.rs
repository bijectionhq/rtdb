//! Live binding decisions and subject reads over a capability-authenticated cell ingress.
use super::{Adapter, Channel, Decision, Metadata, Result, Target, now, typed, wire};
use crate::{HostedCase, vectors::{Fixture, row}};
use bytes::Bytes;
use rtdb_domain::names::PoolName;
use rtdb_typed::{
    erase::binding::{self, BindingIntent, BindingRef, BoundUnit},
    submit::{Mutation, Refusal},
};
use rtdb_value::{coord::DatabaseId, scope::ScopeTagColumn, place::row_key};
use rtdb_wire::grpc::pool;
use tonic::Request;

pub(super) enum Route {
    Direct,
    Member(PoolName),
    Root { pool: PoolName, local: Box<Adapter>, remote: Box<Adapter> },
}

impl Route {
    pub(super) fn target<T>(&self, request: &mut Request<T>) {
        match self {
            Self::Direct => {}
            Self::Member(name) | Self::Root { pool: name, .. } => pool::target(request, name),
        }
    }
}

fn fixture() -> Fixture { Fixture { epoch: now() } }

fn place(tag: u8) -> Vec<u8> { [b"family\0".as_slice(), &[tag]].concat() }

fn reference(tag: u8, intent: BindingIntent) -> BindingRef {
    BindingRef { place: place(tag), subject: [tag; 32], intent }
}

fn applied(decision: Decision) -> Result<u64> {
    match decision {
        Decision::Applied(receipt) => Ok(receipt.position),
        other => Err(format!("expected a committed binding decision, got {other:?}").into()),
    }
}

impl Adapter {
    /// A fresh family forked at genesis with one local and one remote child.
    pub async fn family(
        channel: Channel, metadata: Metadata, root: Target, local: Target, remote: Target,
        home_pool: &str, remote_pool: &str,
    ) -> Result<Self> {
        let home = PoolName::try_from(home_pool.to_owned())?;
        let away = PoolName::try_from(remote_pool.to_owned())?;
        assert_ne!(home, away);
        let features = HostedCase::ALL.into_iter().filter(HostedCase::requires_family)
            .flat_map(HostedCase::features).copied().collect::<Vec<_>>();
        let open = async |target, route| -> Result<Self> {
            let mut adapter = Self::new(channel.clone(), target, metadata.clone(), &features)?;
            adapter.route = route;
            let governed = |def| Mutation::DefineGoverned {
                def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() },
            };
            let setup = fixture().batch(0, vec![
                Mutation::Define(fixture().def("unit_bindings")),
                governed(binding::definition()), governed(binding::attachment_definition()),
            ]);
            applied(adapter.submit_batch(&setup).await.map_err(|error| format!("define on {}: {error}", adapter.target.name))?)?;
            Ok(adapter)
        };
        let local = Box::new(open(local, Route::Member(home.clone())).await?);
        let remote = Box::new(open(remote, Route::Member(away)).await?);
        open(root, Route::Root { pool: home, local, remote }).await
    }

    async fn mint(&mut self, tag: u8, nonce: u8) -> Result<BoundUnit> {
        let request = self.request(wire::PlaceRequest {
            database: self.target.name.clone(),
            identity: Some(wire::place_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            table: Some(typed::table_to_wire(&binding::table())),
            key: row_key(&place(tag), &[tag; 32]).into(),
        });
        let cell = self.data.place(request).await?.into_inner().cell.ok_or("binding placed in Home")?;
        BoundUnit::new_dated(cell, u64::try_from(now().0 / 1000)?, [nonce; 10])
            .ok_or_else(|| "invalid binding mint time".into())
    }

    async fn put_bound(&mut self, retry: u8, binding: BindingRef) -> Result<Decision> {
        let batch = fixture().batch(retry, vec![Mutation::PutBound {
            table: fixture().def("unit_bindings").table,
            row: row(&binding.place, retry, "bound"),
            bindings: vec![binding],
        }]);
        self.submit_batch(&batch).await.map_err(|error| format!("{} put {retry}: {error}", self.target.name).into())
    }

    async fn propose(&mut self, tag: u8) -> Result<BoundUnit> {
        let unit = self.mint(tag, tag).await?;
        applied(self.put_bound(tag, reference(tag, BindingIntent::Propose(unit))).await?)?;
        Ok(unit)
    }

    pub(super) async fn ordered_proposals(&mut self) -> Result<()> {
        let current = self.propose(1).await?;
        applied(self.put_bound(2, reference(1, BindingIntent::Propose(current))).await?)?;
        let binding_ref = reference(1, BindingIntent::Propose(self.mint(1, 2).await?));
        let refused = self.put_bound(3, binding_ref.clone()).await?;
        assert!(refused.refuses(&Refusal::BindingConflict { mutation: 0, current, binding_ref_index: 0, binding_ref }), "{refused:?}");
        Ok(())
    }

    async fn descendant(&mut self, tag: u8) -> Result<(DatabaseId, BoundUnit)> {
        let Route::Root { local, .. } = &mut self.route else { return Err("missing local child".into()) };
        Ok((DatabaseId(local.target.id), local.propose(tag).await?))
    }

    pub(super) async fn binding_lineage(&mut self) -> Result<()> {
        let (descendant, unit) = self.descendant(4).await?;
        applied(self.put_bound(4, reference(4, BindingIntent::Attach { unit, descendant })).await?)?;
        let delete = fixture().batch(5, vec![Mutation::Delete {
            table: binding::attachment_table(), place: place(4), id: unit.anchor().digest().0.to_vec(), units: Default::default(),
        }]);
        assert_eq!(self.submit_batch(&delete).await?, Decision::Refused(Refusal::InvalidMutation { mutation: 0 }));
        self.check_hits(4, unit, descendant, unit).await
    }

    pub(super) async fn binding_adoption(&mut self) -> Result<()> {
        let (descendant, unit) = self.descendant(6).await?;
        applied(self.put_bound(6, reference(6, BindingIntent::Adopt { unit, descendant })).await?)?;
        applied(self.put_bound(7, reference(6, BindingIntent::Existing(unit))).await?)?;
        self.check_hits(6, unit, descendant, unit).await
    }

    pub(super) async fn family_subject_hits(&mut self) -> Result<()> {
        let (descendant, unit) = self.descendant(8).await?;
        let parent = self.mint(8, 10).await?;
        applied(self.put_bound(8, reference(8, BindingIntent::Propose(parent))).await?)?;
        self.check_hits(8, parent, descendant, unit).await
    }

    async fn check_hits(&mut self, tag: u8, parent: BoundUnit, descendant: DatabaseId, child: BoundUnit) -> Result<()> {
        let mut after = Bytes::new();
        let mut members = Vec::new();
        for page_index in 0..8 {
            let request = self.request(wire::ReadRequest {
                database: self.target.name.clone(),
                identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
                queries: vec![wire::Query {
                    predicate: Some(wire::Predicate {
                        table: Some(typed::table_to_wire(&binding::table())),
                        places: vec![place(tag).into()],
                        ..Default::default()
                    }),
                    shape: Some(wire::query::Shape::FamilySubjects(wire::query::FamilySubjects {
                        subject: vec![tag; 32].into(), limit: 1, after,
                        work_budget: Some(wire::WorkBudget { member_visits: 256, rows_scanned: 256 }),
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            });
            let failure = |status: tonic::Status| {
                format!("family page {page_index}: {status}, {:?}", super::status_reason(&status))
            };
            let mut pages = self.data.read(request).await.map_err(failure)?.into_inner();
            let reply = pages.message().await.map_err(failure)?.ok_or("missing family page")?;
            assert_eq!(reply.database_id.as_ref(), self.target.id);
            assert!(pages.message().await?.is_none());
            let Some(wire::read_reply::Outcome::Page(page)) = reply.outcome else {
                return Err(format!("family read refused: {reply:?}").into());
            };
            assert_eq!(page.answers.len(), 1);
            let Some(wire::answer::Answer::FamilySubjects(found)) = &page.answers[0].answer else {
                return Err("missing subject hits".into());
            };
            assert!(found.hits.len() <= 1);
            for hit in &found.hits {
                let unit = if hit.member_database_id.as_ref() == self.target.id { parent } else { child };
                assert_eq!(hit.unit.as_ref(), unit.bytes());
                assert_eq!(hit.place.as_ref(), place(tag));
                assert_eq!(hit.label, hit.place);
                members.push(hit.member_database_id.clone());
            }
            assert_eq!(page.complete, found.next.is_empty());
            if page.complete {
                members.sort();
                let mut expected = [Bytes::copy_from_slice(&self.target.id), Bytes::copy_from_slice(&descendant.0)];
                expected.sort();
                assert_eq!(members, expected);
                return Ok(());
            }
            after = found.next.clone();
        }
        Err("family continuation did not terminate".into())
    }

    pub(super) async fn family_member_relay(&mut self) -> Result<()> {
        let request = self.request(wire::Empty {});
        let features = self.data.capabilities(request).await?.into_inner().features;
        assert!(features.iter().any(|name| name == rtdb_adapter_api::pool_relay::FAMILY_RELAY_FEATURE));
        let Route::Root { pool: home, remote, .. } = &mut self.route else { return Err("missing remote child".into()) };
        let unit = remote.propose(9).await?;
        let descendant = DatabaseId(remote.target.id);
        let Route::Member(away) = &remote.route else { unreachable!() };
        let (home, away) = (home.clone(), away.clone());
        let binding = reference(9, BindingIntent::Adopt { unit, descendant });
        let mut request = self.request(wire::DescendantBindingProbeRequest {
            delegation: None, parent_request_digest: vec![9; 32].into(),
            bindings: vec![typed::append::binding_ref_to_wire(&binding)],
            routed: Some(wire::RoutedFamilyMember {
                root: Bytes::copy_from_slice(&self.target.id), member: Bytes::copy_from_slice(&descendant.0),
                authorized_pool: home.as_str().to_owned(),
            }),
        });
        pool::target_family_member(&mut request, &away, &home);
        let reply = self.data.descendant_binding_probe(request).await?.into_inner();
        assert_eq!(reply.bindings.len(), 1);
        assert!(matches!(&reply.bindings[0].state, Some(wire::binding_probe_result::State::Live(live))
            if live.unit.as_ref() == unit.bytes() && live.issued > 0));
        let parent = self.mint(9, 10).await?;
        applied(self.put_bound(9, reference(9, BindingIntent::Propose(parent))).await?)?;
        self.check_hits(9, parent, descendant, unit).await
    }
}
