//! One parsed invocation of `rtdb` (Pass O §2 `rtdb` CLI command, §3.3): the verb and its flags. A process's
//! configuration is its document (`rtdb_deploy::config::Config`); flags name only that document, the ready-file
//! handshake of a local process, and an operator's own request.

use std::collections::BTreeMap;
use std::path::PathBuf;

use rtdb_deploy::deployment::{CertificateFiles, IdentitySource};
use rtdb_value::error::{Anomaly, Result};

pub(crate) const HELP: &str = "RTDB cell processes\n\n\
Usage: rtdb --build-info\n\
       rtdb run --config FILE [--ready-file FILE] [--parent-stdin]\n\
       rtdb admin OPERATOR --control ADDR --request JSON\n\
       rtdb split OPERATOR --control ADDR --name NAME --receiver N --ranges START:END[,...] [--giver N] [--node NODE-ID] [--shards N]\n\
       rtdb merge OPERATOR --control ADDR --name NAME --shard N\n\
       rtdb move OPERATOR --node ADDR --db-id UUID [--to NODE-ID]\n\
       rtdb drain OPERATOR --node ADDR\n\
       rtdb grant-root show OPERATOR --control ADDR\n\
       rtdb grant-root register OPERATOR --control ADDR --version N --root ID --rule FILE --ceiling FILE\n\
       rtdb grant-root widen OPERATOR --control ADDR --version N --root ID --ceiling FILE\n\
       rtdb grant-root remove OPERATOR --control ADDR --version N --root ID\n\
       rtdb source-credential --config FILE --name NAME --credential-file FILE\n\
       rtdb due-signing-key --config FILE --cell CELL --pool POOL --version N\n\
       rtdb bind-pool-domain --config FILE --pool POOL\n\
       rtdb pool-domains --config FILE --pools POOL[,POOL...]\n\
       rtdb iam-policy cell|pool\n\n\
`run` runs the process its configuration document names: a node, worker, read follower, ingress (the edge) or control\n\
process, on the deployment the same document names, cloud or local. The document is YAML:\n\
  deployment: {cloud: {trust, identity: {issued: {url, caCertificate}} | {certificate: {certificate, privateKey}}, registers: {bucket,\n\
    prefix}, keepers: {zones, quietMs}, domain, objects: {s3 | azure | gcs: ...}, keys: {primaryBucket, replicaBucket,\n\
    kmsKeyArn, replicaKmsKeyArn}, metrics: {namespace}}}\n\
    or {local: {directory, trust, identity: {certificate, privateKey}, keepers, domain, keys: {directory}}}\n\
  process: {node: {peer, cache, quotaBytes, maxRecordBytes, ...}} | {worker: {listen, ...}} | {follower: {peer, cache,\n\
    ...}} | {ingress: {cell, listen, ...}} | {control: {listen, legalErasureBound, ...}}\n\
A follower serves the reads its pool's nodes relay to it; writes and change feeds stay on the database's writer.\n\
A cloud node publishes metrics to the CloudWatch namespace its deployment names.\n\
A node's, a worker's and a follower's `engine` mapping holds their serving-engine settings. A local cell's processes listen on\n\
loopback; only they take --ready-file (written once the process serves) and --parent-stdin (stop when stdin closes).\n\
A node places segments on the keepers that advertise themselves under hint/<cell>/ in the registers; keepers.quietMs is\n\
the keepers' writer silence q, and keepers.zones the cell's keeper zones, where a node reads their hints.\n\
OPERATOR is --trust FILE and either --identity-url URL --identity-ca FILE (the issuance function and its pinned CA bundle) or --certificate FILE --private-key FILE\n\
(a PKCS#8 DER key; the certificate is not renewed).\n\
An admin JSON request is one of {\"operation\":\"create\",\"name\":N,\"pool\":P} (tier, window_secs), drop, fork\n\
(tier, window_secs), restore (keep_undone), move (to_pool), declare_loss (keepers, terminated, statement, confirmed),\n\
route, set_history_window (window_secs, bounded by the pool's HistoryPolicy)\n\
resolve, restore_points or pool_signer (pool); see `admin::Request`.\n\
`split` and `merge` are the admin requests of the same names: `split` gives whole four-byte iid prefixes START:END (END\n\
empty reaches the top of the prefix space; numbers decimal or 0x hex) that shard GIVER (default 0, home) owns to the new\n\
shard RECEIVER, whose writer seat the same record puts on NODE-ID (default: the node that writes the database); `merge`\n\
gives all of SHARD's places back to home.\n\
grant-root administers the cell's roots, whose capability chains every pool of the cell admits; a node's authn names no\n\
account, so a client's authority is a chain from one of them. `show` prints the cell's root set; each edit names VERSION, the set's\n\
next version (shown version + 1), and is refused if another edit landed first. RULE is the JSON signature rule\n\
{\"kind\":\"single\",\"key\":K} or {\"kind\":\"threshold\",\"k\":k,\"keys\":[K...]}, and CEILING the JSON\n\
{\"coverage\":C,\"rights\":[...]} bounding every chain the root signs; `widen` takes a strictly wider ceiling and\n\
`remove` retires the root, so its chains stop admitting. OPERATOR must hold a certificate of the cell's control pool.\n\
source-credential stores the file's credential in the key home of the document's storage domain as NAME, the name a\n\
source binding's credential reference gives; it replaces what NAME held. It runs where the operator holds the key home's\n\
write role, never over the wire: a source's credential never travels in a lifecycle request.\n\
due-signing-key provisions or rotates the pool's wrapped due-ticket signing key at the pool signer's next version.\n\
Run it with the operator's register and due-signing key-home grants.\n\
bind-pool-domain creates the pool's permanent storage-domain binding from the deployment in FILE.\n\
On AWS, run it under the home control role before deploying the pool.\n\
pool-domains reads each requested pool's binding and prints the cell's node_pools Terraform input as JSON.\n\
A node terminates client TLS on its client port (default 6432, on the IP of its peer listener) with the cell's client\n\
certificate. The edge holds no certificate: it reads the SNI of each client's ClientHello and splices the TCP stream to\n\
a node's client port. pgwire clients use direct TLS (sslnegotiation=direct); Flight SQL clients use ALPN h2.\n";

const OPERATOR_FLAGS: &[&str] = &["trust", "identity-url", "identity-ca", "certificate", "private-key"];

pub(crate) struct Arguments { flags: BTreeMap<String, Option<String>> }

impl Arguments {
    pub(crate) fn parse(command: &str, arguments: &[String]) -> Result<Self> {
        let (own, operator): (&[&str], bool) = match command {
            "help" | "--help" | "-h" => (&[], false),
            "run" => (&["config", "ready-file", "parent-stdin"], false),
            "admin" => (&["control", "request"], true),
            "split" => (&["control", "name", "giver", "receiver", "ranges", "node", "shards"], true),
            "merge" => (&["control", "name", "shard"], true),
            "move" => (&["node", "db-id", "to"], true),
            "drain" => (&["node"], true),
            "grant-root show" => (&["control"], true),
            "grant-root register" => (&["control", "version", "root", "rule", "ceiling"], true),
            "grant-root widen" => (&["control", "version", "root", "ceiling"], true),
            "grant-root remove" => (&["control", "version", "root"], true),
            "source-credential" => (&["config", "name", "credential-file"], false),
            "due-signing-key" => (&["config", "cell", "pool", "version"], false),
            "bind-pool-domain" => (&["config", "pool"], false),
            "pool-domains" => (&["config", "pools"], false),
            _ => return Err(usage(format!("Unknown command {command}"))),
        };
        let mut flags = BTreeMap::new();
        let mut iterator = arguments.iter().peekable();
        while let Some(flag) = iterator.next() {
            let name = flag.strip_prefix("--").ok_or_else(|| usage(format!("Unexpected argument {flag}")))?;
            if !own.contains(&name) && !(operator && OPERATOR_FLAGS.contains(&name)) {
                return Err(usage(format!("Unknown {command} option {flag}")));
            }
            let value = if iterator.peek().is_some_and(|next| !next.starts_with("--")) { iterator.next().cloned() } else { None };
            flags.insert(name.to_owned(), value);
        }
        Ok(Self { flags })
    }

    pub(crate) fn optional(&self, name: &str) -> Option<&str> { self.flags.get(name).and_then(|value| value.as_deref()) }
    pub(crate) fn required(&self, name: &str) -> Result<&str> { self.optional(name).ok_or_else(|| usage(format!("--{name} is required"))) }
    pub(crate) fn present(&self, name: &str) -> bool { self.flags.contains_key(name) }

    pub(crate) fn required_number<T: std::str::FromStr>(&self, name: &str) -> Result<T> {
        self.required(name)?.parse().map_err(|_| usage(format!("--{name} must be a number")))
    }

    /// The ranges of `--ranges START:END[,START:END...]`, each bound a decimal or `0x` hex number of a four-byte prefix, an
    /// empty END reaching the top of the prefix space.
    pub(crate) fn ranges(&self) -> Result<Vec<rtdb_cell::admin::PrefixRange>> {
        fn number(text: &str) -> Result<u32> {
            let parsed = match text.strip_prefix("0x") {
                Some(hex) => u32::from_str_radix(hex, 16),
                None => text.parse(),
            };
            parsed.map_err(|_| usage(format!("--ranges names a prefix that is not a four-byte number: {text}")))
        }
        self.required("ranges")?.split(',').map(|range| {
            let (start, end) = range.split_once(':').ok_or_else(|| usage(format!("--ranges takes START:END, not {range}")))?;
            Ok(rtdb_cell::admin::PrefixRange { start: number(start)?, end: if end.is_empty() { None } else { Some(number(end)?) } })
        }).collect()
    }

    /// The configuration document `--config` names, resolving `SecretRef::Env` fields against the process environment.
    pub(crate) fn config(&self) -> Result<rtdb_deploy::config::Config> {
        let path = self.required("config")?;
        let environment = rtdb_deploy::secret::Environment::from_process();
        rtdb_deploy::config::Config::decode_with_environment(&std::fs::read_to_string(path).map_err(io)?, &environment)
    }

    /// An operator's trust anchors and identity: `--trust`, and `--identity-url` or `--certificate` with
    /// `--private-key`.
    pub(crate) fn operator(&self) -> Result<(PathBuf, IdentitySource)> {
        let trust = PathBuf::from(self.required("trust")?);
        let source = match self.optional("identity-url") {
            Some(url) => IdentitySource::Issued {
                url: url.to_owned(),
                ca_certificate: std::fs::read_to_string(self.required("identity-ca")?).map_err(io)?,
            },
            None => IdentitySource::Certificate(CertificateFiles {
                certificate: self.required("certificate")?.into(),
                private_key: self.required("private-key")?.into(),
            }),
        };
        Ok((trust, source))
    }
}

pub(crate) fn usage(message: String) -> Anomaly { Anomaly::from_code(crate::errors::USAGE, format!("{message}\n\n{HELP}")) }
pub(crate) fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(crate::errors::IO, error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(command: &str, options: &[&str]) -> Result<Arguments> {
        Arguments::parse(command, &options.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>())
    }

    #[test]
    fn no_flag_carries_a_processs_configuration() {
        assert!(parsed("run", &["--config", "/etc/rtdb.yaml", "--ready-file", "/tmp/ready", "--parent-stdin"]).is_ok());
        for flag in ["--registers", "--peer", "--q-cell-ms", "--zones", "--local", "--trust"] {
            assert_eq!(parsed("run", &["--config", "/etc/rtdb.yaml", flag, "x"]).err().unwrap().code.name, "rtdb.cli/usage", "{flag}");
        }
        for retired in ["node", "worker", "ingress", "control"] {
            assert!(parsed(retired, &[]).is_err(), "{retired} runs through `run`");
        }
    }

    #[test]
    fn split_and_merge_take_the_fields_of_their_admin_requests() {
        let split = parsed("split", &["--trust", "/t.pem", "--identity-url", "u", "--control", "a:1", "--name", "orders", "--receiver", "1",
            "--ranges", "0x40000000:0x80000000,3221225472:"]).unwrap();
        assert_eq!(split.ranges().unwrap(), vec![
            rtdb_cell::admin::PrefixRange { start: 0x4000_0000, end: Some(0x8000_0000) },
            rtdb_cell::admin::PrefixRange { start: 0xc000_0000, end: None },
        ]);
        assert!(parsed("split", &["--ranges", "5"]).unwrap().ranges().is_err(), "a range names both bounds");
        assert!(parsed("merge", &["--shard", "1", "--giver", "0"]).is_err(), "a merge has no giver");
    }

    #[test]
    fn a_retired_follower_flag_is_refused_by_name_with_no_alias() {
        for command in ["run", "admin", "split", "merge", "move", "drain"] {
            let refused = parsed(command, &["--native-follower"]).err().unwrap();
            assert_eq!(refused.code.name, "rtdb.cli/usage", "{command}");
            assert!(refused.message.as_deref().unwrap_or_default().starts_with(&format!("Unknown {command} option --native-follower")), "{refused:?}");
        }
        let refused = parsed("node", &["--multi", "--native-follower"]).err().unwrap();
        assert!(refused.message.as_deref().unwrap_or_default().starts_with("Unknown command node"), "{refused:?}");
        assert!(HELP.contains("{follower: {peer, cache"), "a follower runs through `run --config`");
    }

    #[test]
    fn an_operator_names_its_own_identity() {
        let ca_file = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let (trust, source) = parsed("drain", &["--trust", "/t.pem", "--identity-url", "https://issuer", "--identity-ca", ca_file, "--node", "a:1"]).unwrap().operator().unwrap();
        assert_eq!((trust, source), (PathBuf::from("/t.pem"), IdentitySource::Issued {
            url: "https://issuer".into(), ca_certificate: include_str!("../Cargo.toml").into(),
        }));
        let fixed = parsed("move", &["--trust", "/t.pem", "--certificate", "/c.pem", "--private-key", "/k.der"]).unwrap().operator().unwrap().1;
        assert_eq!(fixed, IdentitySource::Certificate(CertificateFiles { certificate: "/c.pem".into(), private_key: "/k.der".into() }));
        assert!(parsed("move", &["--trust", "/t.pem"]).unwrap().operator().is_err());
        assert!(parsed("source-credential", &["--trust", "/t.pem"]).is_err(), "a key-home verb runs under the document's deployment");
    }

    #[test]
    fn a_grant_root_action_takes_only_its_own_flags() {
        let ca_file = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let register = parsed("grant-root register", &[
            "--trust", "/t.pem", "--identity-url", "https://issuer", "--identity-ca", ca_file,
            "--control", "c:1", "--version", "4",
            "--root", "gateway", "--rule", "/rule.json", "--ceiling", "/ceiling.json",
        ]).unwrap();
        assert_eq!(register.required_number::<u64>("version").unwrap(), 4);
        assert_eq!(register.required("root").unwrap(), "gateway");
        assert!(register.operator().is_ok());
        assert!(parsed("grant-root remove", &["--control", "c:1", "--version", "5", "--root", "gateway"]).is_ok());
        assert!(parsed("grant-root remove", &["--rule", "/rule.json"]).is_err(), "a removal names no rule");
        assert!(parsed("grant-root widen", &["--rule", "/rule.json"]).is_err(), "a widening keeps the root's rule");
        assert!(parsed("grant-root show", &["--version", "1"]).is_err(), "a read names no version");
        assert!(parsed("grant-root rotate", &[]).is_err());
    }

    #[test]
    fn no_grant_root_action_names_a_pool() {
        for action in crate::grant_root::ACTIONS {
            assert!(
                parsed(&format!("grant-root {action}"), &["--control", "c:1", "--pool", "orders"]).is_err(),
                "grant-root {action} is the cell's, so --pool is refused",
            );
        }
    }
}
