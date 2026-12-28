//! Family erasure over a capability-authenticated cell ingress.
use super::{Adapter, Channel, Decision, Metadata, Result, Target, now};
use rtdb_conformance::{HostedCase, vectors::{Fixture, row}};
use rtdb_client_api::submit::{EraseUnits, Mutation, Refusal};

fn fixture() -> Fixture { Fixture { epoch: now() } }

fn applied(decision: Decision) -> Result<u64> {
    rtdb_conformance::applied_position(&decision)
        .ok_or_else(|| format!("expected a committed decision, got {decision:?}").into())
}

impl Adapter {
    /// A fresh family forked at genesis with one child in the pool of its root.
    pub async fn family(
        channel: Channel, metadata: Metadata, root: Target, local: Target,
    ) -> Result<Self> {
        let features = HostedCase::ALL.into_iter().filter(HostedCase::requires_family)
            .flat_map(HostedCase::features).copied().collect::<Vec<_>>();
        let open = async |target| -> Result<Self> {
            let mut adapter = Self::new(channel.clone(), target, metadata.clone(), &features)?;
            let setup = fixture().batch(0, vec![Mutation::Define(fixture().def("scopes"))]);
            applied(adapter.submit_batch(&setup).await.map_err(|error| format!("define on {}: {error}", adapter.target.name))?)?;
            Ok(adapter)
        };
        let local = Box::new(open(local).await?);
        let mut root = open(root).await?;
        root.local = Some(local);
        Ok(root)
    }

    pub(super) async fn family_scope_keys(&mut self) -> Result<()> {
        let key = vec![0, 255];
        let put = |retry, scope| {
            let mut image = row(b"place", retry, "scoped");
            image.units = [scope].into();
            fixture().batch(retry, vec![Mutation::Put { table: fixture().def("scopes").table, row: image }])
        };
        let Some(local) = &mut self.local else { return Err("missing local child".into()) };
        applied(local.submit_batch(&put(1, key.clone())).await?)?;
        let erase = Mutation::Erase(EraseUnits { units: [key.clone()].into(), permit: [7; 32], requested_at: None });
        applied(self.submit_batch(&fixture().batch(2, vec![erase])).await?)?;
        let Some(local) = &mut self.local else { return Err("missing local child".into()) };
        let refused = local.submit_batch(&put(3, key.clone())).await?;
        assert!(refused.refuses(&Refusal::Erased { mutation: 0, unit: key }), "{refused:?}");
        applied(local.submit_batch(&put(4, vec![0, 255, 0])).await?)?;
        Ok(())
    }
}
