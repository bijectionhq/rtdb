use rtdb_conformance::{HostedCase, Result, adapter::{Adapter, Metadata, Target}};
use rtdb_host::memory::family_ingress::with_family_ingress;

#[tokio::test]
async fn family_conformance() -> Result<()> {
    with_family_ingress(async |family| {
        let target = |name: &str, id| Target { name: name.into(), id, writer_epoch: None };
        let mut metadata = Metadata {
            authorization: Some(family.authorization.parse()?),
            capability_chain: Some(family.writer.encode_base64url().parse()?),
        };
        for value in [&mut metadata.authorization, &mut metadata.capability_chain].into_iter().flatten() {
            value.set_sensitive(true);
        }
        let mut adapter = Adapter::family(
            family.channel, metadata,
            target("family-root", *family.root_id.0.as_bytes()),
            target("family-local", *family.local_id.0.as_bytes()),
            target("family-child", *family.child_id.0.as_bytes()),
            "pool-a", "pool-b",
        ).await?;
        let mut failures = Vec::new();
        for case in HostedCase::ALL.into_iter().filter(HostedCase::requires_family) {
            match tokio::time::timeout(std::time::Duration::from_secs(30), case.run(&mut adapter, "pool-a"))
                .await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failures.push(format!("{case:?}: {error}")),
                Err(_) => failures.push(format!("{case:?} timed out")),
            }
        }
        if failures.is_empty() { Ok(()) } else { Err(failures.join("\n").into()) }
    }).await
}
