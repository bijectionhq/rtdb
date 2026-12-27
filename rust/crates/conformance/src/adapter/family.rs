//! Live binding decisions over a capability-authenticated cell ingress.
use super::{Adapter, Channel, Decision, Metadata, Result, Target, now, typed, wire};
use crate::{HostedCase, vectors::{Fixture, row}};
use bytes::Bytes;
use rtdb_domain::names::PoolName;
use rtdb_typed_model::{erase::binding::{self, BindingIntent, BindingRef, BoundUnit}, submit::{Mutation, Refusal}};
use {rtdb_value::{coord::DatabaseId, place::row_key}, rtdb_domain::scope::ScopeTagColumn};
use rtdb_wire::grpc::pool;
use tonic::Request;

pub(super) enum Route {
    Direct,
    Member(PoolName),
    Root { pool: PoolName, local: Box<Adapter> },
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
    /// A fresh family forked at genesis with one child in the pool of its root.
    pub async fn family(
        channel: Channel, metadata: Metadata, root: Target, local: Target, home_pool: &str,
    ) -> Result<Self> {
        let home = PoolName::try_from(home_pool.to_owned())?;
        let features = HostedCase::ALL.into_iter().filter(HostedCase::requires_family)
            .flat_map(HostedCase::features).copied().collect::<Vec<_>>();
        let open = async |target, route| -> Result<Self> {
            let mut adapter = Self::new(channel.clone(), target, metadata.clone(), &features)?;
            adapter.route = route;
            let governed = |def| Mutation::DefineGoverned {
                def, visibility: ScopeTagColumn { column: rtdb_typed_model::model::PLACE.into() },
            };
            let setup = fixture().batch(0, vec![
                Mutation::Define(fixture().def("unit_bindings")),
                governed(rtdb_typed_model::erase::binding::definition()), governed(rtdb_typed_model::erase::binding::attachment_definition()),
            ]);
            applied(adapter.submit_batch(&setup).await.map_err(|error| format!("define on {}: {error}", adapter.target.name))?)?;
            Ok(adapter)
        };
        let local = Box::new(open(local, Route::Member(home.clone())).await?);
        open(root, Route::Root { pool: home, local }).await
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
        Ok(())
    }

    pub(super) async fn binding_adoption(&mut self) -> Result<()> {
        let (descendant, unit) = self.descendant(6).await?;
        applied(self.put_bound(6, reference(6, BindingIntent::Adopt { unit, descendant })).await?)?;
        applied(self.put_bound(7, reference(6, BindingIntent::Existing(unit))).await?)?;
        Ok(())
    }
}
