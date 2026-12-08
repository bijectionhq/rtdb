//! The one way to obtain a running process (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine once
//! and builds the log tier from the providers' keeper boundary. No caller chooses engine parts; [`Providers`] is the
//! only variation between production and test.

use rtdb_value::error::Result;

use crate::driver::HostDriver;
use crate::handle::HostHandle;
use crate::providers::Providers;
use crate::spec::{ProcessSpec, Role};

/// Assembles the process `spec` describes over `providers`. Run the returned driver to run the process.
pub async fn assemble(spec: ProcessSpec, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    match spec.role {
        Role::Node(sections) => crate::process::start_node(sections, providers).await,
    }
}
