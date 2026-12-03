use std::{collections::BTreeSet, io, sync::Arc, time::Duration};

use kernel_logkeeper::stream::{
    journal::kernel::ClientTransport,
    transport::{journal_url_entries, named_url},
};

use super::{
    IdentityId, JournalTrustAnchor, KeeperId, KeeperTransport, KeyedNamespace, Lsn, Params, Reader,
    Result, Stamp, stamp,
};

pub use kernel_logkeeper::stream::{
    transport::Credentials, writer::session::Writer as KernelJournal,
};

/// A configured journal identity and its named keeper routes.
/// Calls use the principal bound to the supplied transport.
#[derive(Clone)]
pub struct JournalClient {
    transport: Arc<dyn KeeperTransport>,
    anchor: Arc<JournalTrustAnchor>,
    keepers: Vec<KeeperId>,
}

impl JournalClient {
    /// Connect to named routes using the configured TLS principal and journal trust anchor.
    pub fn connect(
        url: &str,
        credentials: &Credentials,
        anchor: Arc<JournalTrustAnchor>,
        deadline: Duration,
    ) -> io::Result<Self> {
        let routes = journal_url_entries(url)?;
        let transport = ClientTransport::new(credentials, &routes, deadline)?;
        Self::from_routes(transport, anchor, routes)
    }

    /// Authenticate bootstrap endpoints and return their named URL for the deployment binding.
    pub async fn discover(
        url: &str,
        credentials: &Credentials,
        anchor: Arc<JournalTrustAnchor>,
        deadline: Duration,
    ) -> io::Result<(Self, String)> {
        let (transport, routes) = ClientTransport::discover(credentials, url, deadline).await?;
        let url = named_url(&routes);
        let client = Self::from_routes(transport, anchor, routes)?;
        Ok((client, url))
    }

    fn from_routes(
        transport: ClientTransport,
        anchor: Arc<JournalTrustAnchor>,
        routes: Vec<(KeeperId, String)>,
    ) -> io::Result<Self> {
        let keepers = routes.into_iter().map(|(keeper, _)| keeper).collect();
        Self::from_transport(Arc::new(transport), anchor, keepers)
    }

    /// Bind an existing authenticated transport to the deployment's named endpoints.
    pub fn from_transport(
        transport: Arc<dyn KeeperTransport>,
        anchor: Arc<JournalTrustAnchor>,
        keepers: Vec<KeeperId>,
    ) -> io::Result<Self> {
        let unique: BTreeSet<_> = keepers.iter().copied().collect();
        if keepers.is_empty() || unique.len() != keepers.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected distinct named keeper routes",
            ));
        }
        Ok(Self {
            transport,
            anchor,
            keepers,
        })
    }

    /// The configured root of trust for verifying this deployment's history.
    pub fn anchor(&self) -> &JournalTrustAnchor {
        &self.anchor
    }

    /// The configured transport destinations in deployment order.
    pub fn keeper_routes(&self) -> &[KeeperId] {
        &self.keepers
    }

    /// Open a fresh proposer for one RTDB residence. Cloning the result shares that proposer.
    pub fn writer(&self) -> KernelJournal {
        KernelJournal::from_keepers(
            self.transport.clone(),
            self.anchor.clone(),
            self.keepers.clone(),
        )
    }

    /// Open the Reader surface using this client's credentials.
    pub fn reader(&self) -> impl Reader + use<> {
        self.writer()
    }

    /// Verify the roster revision used to derive this namespace's keyed addresses.
    /// Use the same creator, revision and parameters when reopening a commissioned namespace.
    pub async fn keyed_namespace(
        &self,
        creator: IdentityId,
        roster_at: Lsn,
        params: Params,
        writer_quiet_ms: u64,
    ) -> io::Result<KeyedNamespace> {
        let roster = self
            .writer()
            .verified_chain(self.anchor.stream())
            .await
            .map_err(io::Error::other)?;
        KeyedNamespace::from_verified_roster(
            &self.anchor,
            &roster,
            creator,
            roster_at,
            params,
            writer_quiet_ms,
        )
    }

    /// Ask one keeper to sign its time interval for a fresh challenge.
    /// The client principal can request stamps. Verify the signed replies against the roster with `verify_stamps`.
    pub async fn stamp(&self, keeper: KeeperId, challenge: [u8; 32]) -> Result<Stamp> {
        stamp(self.transport.as_ref(), keeper, challenge).await
    }
}
