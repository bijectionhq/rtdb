<!--
SPDX-License-Identifier: Apache-2.0
-->

# RTDB security policy

## Reporting a vulnerability

Report vulnerabilities privately through [RTDB's GitHub security advisories](https://github.com/bijectionhq/rtdb/security/advisories/new).
Include the RTDB and Logkeeper revisions, the affected interface and the conditions needed to observe the issue.

## Dependencies and deployment

The [root Cargo lock](Cargo.lock) records the Rust dependency revisions.
Use the [RTDB release manifest](rust/release/README.adoc#_release_manifest) to match the node image, identity issuer, Terraform modules and Logkeeper.
The [cell module guide](aws/terraform/rtdb-cell/README.adoc) describes the serving network, identity and access grants used by an RTDB deployment.

The inherited [XTDB security policy](https://github.com/bijectionhq/rtdb/blob/96296767365ab708ee9aabcc1997f8b472591853/SECURITY.md) is archived at RTDB revision `96296767365`.
