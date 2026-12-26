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
       rtdb members OPERATOR --control ADDR\n\
       rtdb move OPERATOR --control ADDR --pool POOL --node UUID --db-id UUID [--to NODE-ID]\n\
       rtdb drain OPERATOR --control ADDR --pool POOL --node UUID\n\
       rtdb grant-root show OPERATOR --control ADDR\n\
       rtdb grant-root register OPERATOR --control ADDR --version N --root ID --rule FILE --ceiling FILE\n\
       rtdb grant-root widen OPERATOR --control ADDR --version N --root ID --ceiling FILE\n\
       rtdb grant-root remove OPERATOR --control ADDR --version N --root ID\n\
       rtdb store-admission show OPERATOR --control ADDR\n\
       rtdb store-admission set OPERATOR --control ADDR --expected-generation N --revisions COMMIT[,COMMIT...]\n\
       rtdb due-signing-key --config FILE --cell CELL --pool POOL --version N\n\
       rtdb destroyed-keeper-store --config FILE --cell CELL --keeper UUID --store UUID --statement TEXT\n\
       rtdb ended-node-logs --config FILE --cell CELL --pool POOL --node UUID --statement TEXT\n\
       rtdb destroyed-region OPERATOR --control ADDR --db-id DATABASE --lost-cell CELL --loss UUID --statement TEXT\n\
                    --holds none-stand --readings HEX --read-micros N | --holds released --release HEX | --holds no-installation\n\
       rtdb release-import OPERATOR --control ADDR --lost-cell CELL --loss UUID --source DATABASE --db-id DATABASE\n\
       rtdb bind-pool-domain --config FILE --pool POOL\n\
       rtdb move-domain-media --from FILE --config FILE\n\
       rtdb pool-domains --config FILE --pools POOL[,POOL...]\n\
       rtdb head-look --bucket BUCKET --region REGION --cell CELL --domain DOMAIN --db-id UUID [--head-version N] [--position N]\n\
       rtdb birth-look --bucket BUCKET --region REGION --cell CELL --domain DOMAIN --db-id UUID\n\
       rtdb iam-policy cell|pool\n\n\
`run` runs the process its configuration document names: a node, worker, read follower, ingress (the edge) or control\n\
process, on the deployment the same document names, cloud or local. The document is YAML:\n\
  deployment: {cloud: {trust, identity: {issued: {url, caCertificate}} | {certificate: {certificate, privateKey}}, registers: {bucket,\n\
    prefix}, keepers: {zones, quietMs}, domain, objects: {s3: {bucket, prefix}}, keys: {primaryBucket, replicaBucket,\n\
    kmsKeyArn, replicaKmsKeyArn}, recoveryHistoryBucket, recoveryWitness: {table, clockErrorBoundMs}, metrics: {namespace}}}\n\
    or {local: {directory, trust, identity: {certificate, privateKey}, keepers, domain, keys: {directory}}}\n\
  process: {node: {peer, cache, quotaBytes, maxRecordBytes, ...}} | {worker: {peer, ...}} | {follower: {peer, cache,\n\
    ...}} | {ingress: {cell, listen, ...}} | {control: {peer, operator, legalErasureBound, ...}}\n\
    or {local: {controlIdentity: {certificate, privateKey}, control: {...}, node: {...}}} for deployment.local only\n\
A follower serves the reads its pool's nodes relay to it; writes and change feeds stay on the database's writer.\n\
A cloud node publishes metrics to the CloudWatch namespace its deployment names.\n\
A node's, a worker's and a follower's `engine` mapping holds their serving-engine settings. A local cell's processes listen on\n\
loopback; only they take --ready-file (written once all configured hosts serve) and --parent-stdin (stop when stdin closes).\n\
A local deployment's node serves plaintext pgwire and gRPC on the loopback addresses process.node.local: {pgwire, grpc}\n\
names; engine.flightSql: null unmounts Flight SQL.\n\
A node places segments on the keepers that advertise themselves under hint/<cell>/ in the registers; keepers.quietMs is\n\
the keepers' writer silence q, and keepers.zones the cell's keeper zones, where a node reads their hints.\n\
OPERATOR is --trust FILE and either --identity-url URL --identity-ca FILE (the issuance function and its pinned CA bundle) or --certificate FILE --private-key FILE\n\
(a PKCS#8 DER key; the certificate is not renewed).\n\
An admin JSON request is one of {\"operation\":\"create\",\"name\":N,\"pool\":P} (window_secs, tenant_grants), drop (writer_epoch, holds,\n\
holds_read_after_quarantine, owed_counters_abandoned), fork\n\
(tier, window_secs), restore (holds, keep_undone), move (to_pool), declare_loss (keepers, replaced, terminated, statement, confirmed, holds, retry_key),\n\
route, set_history_window (window_secs, bounded by the pool's HistoryPolicy)\n\
resolve, restore_points, pool_signer (pool), members (pool), settle_member (pool, node, instance, because),\n\
read_pool_kek (pool) or rotate_pool_kek (pool, replaces); see `admin::Request`.\n\
drop needs three steps in this order. Suspend the database with the Suspend call of rtdb.cell.v1. Then look at its legal\n\
holds. Then send drop with writer_epoch, the epoch in the suspension receipt, and holds, what the owner of the holds\n\
decided. The holds object names dropped, listed, restore (the hidden restore digest or null), and decision.\n\
Only use target_only for a database that no hold can cover. A parent_end names the parent and its read position.\n\
A none_stands or released decision carries fence_version, the fence version in the same receipt, or null for a\n\
quarantined database. lost_keepers (keepers, terminated, statement, confirmed, as in declare_loss) is needed only when a restore\n\
hides the database and the keepers of its segment are gone. RTDB refuses a drop without an epoch, and one whose epoch or fence is another because the database was\n\
resumed: suspend it and look at the holds again. It cannot check that no hold was placed between the look and the suspension, so never look\n\
first. A quarantined database cannot be suspended, and its drop needs these steps instead: send read_quarantine (name), which\n\
answers the writer_epoch to name and the digest of the quarantine. Then look at the legal holds in the custody ledger. Then send\n\
drop with that writer_epoch and with holds_read_after_quarantine, the digest. By that you state that you read the holds after\n\
the quarantine, which RTDB cannot check. A hold committed just before it is missing from an earlier look. A drop without the\n\
digest is refused, and so is one that names a digest for a database that is not quarantined.\n\
A drop is refused while the database owes owner counters. Resume it and settle them, or send owed_counters_abandoned: true\n\
to give them up.\n\
restore undoes commits, and a legal hold is a commit. holds is what the owner of the holds decided, with the id of the\n\
database: {\"restored\":DB,\"basis\":{\"no_installation\":{\"last_commit\":N}}} for a database of no installation, or the basis\n\
{\"released\":{\"statement\":[32 bytes],\"last_commit\":N}} for holds that a signed statement released. RTDB cannot check it. Take\n\
last_commit from restore_points before you look at the holds. If anything was committed since, the call is refused with\n\
rtdb/head-moved: ask again and look again, or suspend a database that is written all the time. A suspended\n\
database takes only {\"none_stands\":{\"writer_epoch\":E,\"retry_key\":[bytes],\"fence\":{\"position\":P,\"time_micros\":T}}}\n\
with the values of its suspension receipt: no hold stood while that suspension stood, and the restore ends it.\n\
Never send restore for a database of a hosted installation. The command restores a running database by its name. It checks no\n\
suspension there, does not look at the legal holds and does not tell the installation. Commits and holds would be undone, and the\n\
installation would stop without a receipt for it. Such a database is restored only by the service that runs the installation,\n\
which suspends it first. RTDB cannot tell such a database from another one, so it takes no_installation for it. Never state\n\
that: it is false, and it hides the holds that the restore undoes. Its\n\
name is installation-domain- and 32 hexadecimal digits, and the ledger of its holds is ledger- and an id. A branch can have\n\
another name, so another name proves nothing. If you do not know who created the database, ask before you restore it.\n\
When a restore gave no answer, the same request can be sent again, unchanged. It cannot undo anything twice: a restore is a\n\
commit itself, so once it landed, the request with its old N is refused with rtdb/head-moved. That refusal means that the\n\
restore landed or that somebody committed. Then look at the data, and at the holds, before you order anything. Never only put\n\
the new last_commit into the request: that is another order, and it undoes everything that was committed since. If a request\n\
or restore_points is refused with rtdb.multi/log-refused-busy, the\n\
restore can still stand halfway. The database does not open then, and RTDB finishes the restore or takes it back by itself,\n\
five minutes after it began. While that fails, RTDB tries again after at most a minute, without an end. The refusal stays.\n\
After an hour the alert RtdbRestoreUnfinished names the database. From the fifth failure on, each try writes the warning\n\
\"A due item escalated\" to the log of a node of the pool, with the key of a restore due, which names the database, and the\n\
error code. The usual cause is that the keepers of the restore do not answer, before it stored its receipt. Bring them back.\n\
If they are lost for good, declare_loss gives the restore up, as described below. A restore that stored its receipt is finished\n\
without them.\n\
A suspended database answers no restore_points. Never send its restore again with a new suspension before you looked at the data.\n\
declare_loss needs a retry_key, a JSON array of 32 bytes: first the time you make it, in Unix milliseconds as 8 big-endian\n\
bytes, then 24 random bytes. A digest is refused. Keep the key before you send. When no answer came, repeat the same request\n\
with the same key: it answers the one outcome, for any operator, and never makes a second successor. Each repeated call\n\
can take the whole wait again. The key refuses a changed statement. If the database has moved on, the call says so and\n\
declares nothing: look at the database again, and use a new key only if it is still lost.\n\
Do not declare a database lost only because it is slow. One that can still be read is not lost. A keeper that restarts is\n\
silent for up to its hint_ttl_secs (30 s) plus the time of its start, and the call can wait for less. So wait longer than that\n\
before you name a silent keeper, and name only one whose instance is terminated for good. The successor holds nothing\n\
that was written after the surviving point. The declaration also ends the lost log for good. The\n\
last part of the lost log and its keys stay until the owner of the holds decides about exactly this loss, with the call\n\
DecideLossHolds of rtdb.cell.v1. The decision for a drop of the successor does not count. After 24 hours without one an alert\n\
comes. Kept is not readable: no RTDB command reads these commits back, and a copy of the bucket or of a keeper's disk is\n\
encrypted. After the decision their keys are destroyed. So if somebody needs the last commits, save them as readable data before\n\
you declare the loss.\n\
State what you found in holds: \"none_known\" when no hold is known that can cover commits after the surviving point, or\n\
\"loss_accepted\" when one may, or when you cannot tell, and the loss is accepted all the same. RTDB does not check it, and it\n\
releases nothing: only the later decision does. A call without it is refused, and the End keeps your answer, your principal\n\
and the time.\n\
If the keepers of the segment before are lost for good as well, and no checkpoint covers its end, the call is refused. Then\n\
name each member of that segment that is gone in replaced, a second list beside keepers, under a new key. Name them one by\n\
one, and only after the cloud provider's own record shows for each that its instance is terminated and its store deleted. That\n\
it does not answer is no proof. The successor starts at the newest checkpoint, so commits above it that callers saw as\n\
committed are lost too. RTDB asks every member again. One that answers refutes the statement, and a silent one that you did not\n\
name refuses the call. If a statement is false and that keeper stays silent, those commits are destroyed for good although it\n\
still had them. Start a keeper that still has its disk first: one member of that segment is enough to keep them. The End\n\
records your principal and what was given up. The outcome is final. When the object store, a key or a permission fails, nothing\n\
is declared: repair that and repeat the call with the same key.\n\
When only a pending restore lost its keepers, name those keepers: the call gives that restore up, declares nothing and answers\n\
rtdb.multi/loss-refuted. The database is as it was before the restore. Order a new restore under a new\n\
key, with the last_commit that restore_points answers now. If the restore had stored its receipt before, it is decided and\n\
cannot be given up. RTDB then finishes it from the receipt without those keepers, and declare_loss does that too. When it cannot, the\n\
call is refused with rtdb/restore-evidence, and the code in the log of the restore due says why. If an erase ledger lost an\n\
entry, only drop ends the database. If the receipt cannot be read, or if the restore undid nothing and only recorded a\n\
dependency of the hosted service, no RTDB command ends this state. The second kind goes on when a quorum of those keepers is back with\n\
their disks. Until then the database does not open, and every erase that needs it stays owed. So never destroy the disks of\n\
those keepers while that refusal stands.\n\
members prints every process advertised in the Cell's pools with the RTDB commit it was built from, as one JSON object.\n\
A process whose lease lapsed is listed, because it may still run. One that is missing is not known to have stopped.\n\
settle_member states that a lapsed process ended, by the pool, node and instance that members prints, and because says how\n\
that is known: its task was stopped or its host terminated, not that it is silent. The instance can never join again and\n\
is listed as ended, with who said so. The first statement stays. It decides no authority. A control replica has no record\n\
to settle. Before the first statement, every process of the pool and every ingress and control replica of the cell must\n\
run a build that has this command, and none may go back to an older one after it. The command does not check this. An\n\
older build cannot read the ended record, so it cannot establish that writer's absence, which fence recovery needs.\n\
read_pool_kek answers the newest generation of the key-encryption key that wraps a pool's segment keys, and who ordered it.\n\
rotate_pool_kek replaces the generation that replaces names, which must be the newest one. After a lost answer send the same\n\
request again: it finishes the same rotation and starts no second one. Any other generation is refused with\n\
rtdb.cell/pool-kek-generation. A rotation protects only log segments created after it, and a node can seal under the old key\n\
for 30 seconds more.\n\
It wraps no older segment key again, retires no old key and leaves the pool's lineage key alone. So it does not by itself answer a\n\
leaked key: whoever holds the old one and can read the key bucket still reads the older segments.\n\
read_stale_work_bound names a founder database UUID and reads its declaration and revision.\n\
raise_stale_work_bound names founder, expected_revision, bound_micros and retry_key. The key is a JSON array of 32\n\
byte values. The first eight encode the big-endian Unix millisecond issue time. The rest are the fixed caller nonce.\n\
rotate_founder_trust names expected_revision and roots_der (an array of regional X.509 DER byte arrays).\n\
Commit the successor set before configuring Control to issue fresh founder entries under it.\n\
grant-root administers the cell's roots, whose capability chains every pool of the cell admits; a node's authn names no\n\
account, so a client's authority is a chain from one of them. `show` prints the cell's root set; each edit names VERSION, the set's\n\
next version (shown version + 1), and is refused if another edit landed first. RULE is the JSON signature rule\n\
{\"kind\":\"single\",\"key\":K} or {\"kind\":\"threshold\",\"k\":k,\"keys\":[K...]}, and CEILING the JSON\n\
{\"coverage\":C,\"rights\":[...]} bounding every chain the root signs; `widen` takes a strictly wider ceiling and\n\
`remove` retires the root, so its chains stop admitting. OPERATOR requires a named operator certificate. --control addresses Control’s operator listener.\n\
store-admission names the RTDB builds that may write in the cell, by the full commit each was built from. A cell that\n\
has none recorded is at generation 0 and admits every build. `set` records generation N + 1; a rollback is a later\n\
generation that lists the earlier build again. A node whose build is not listed stops writing, hands its databases\n\
off and exits. Repeat the same `set` until `floor` reaches the generation: from then on the keepers refuse every new\n\
append a node began under an older one, even a node that was paused. Every node must run a build that has this command.\n\
It does not make two builds fit for one pool. Builds from RTDB db6e56b1 on put a new kind of due, restore, into the queue of the\n\
pool, and an older build cannot read its key. So stop every older node of a pool before the first such node starts there, and\n\
start no older node in it afterwards.\n\
due-signing-key provisions or rotates the pool's wrapped due-ticket signing key at the pool signer's next version.\n\
Run it with the operator's register and due-signing key-home grants, after bind-pool-domain. It refuses a pool without a\n\
storage domain, and one whose media are being moved.\n\
destroyed-keeper-store records for good that the store STORE of keeper KEEPER is destroyed, with a statement of how that\n\
is known. The cell then stops waiting for that store to confirm that it dropped its segments, and a dropped database may\n\
be destroyed although only that store could still have served part of its log. A database that is not dropped then drops a\n\
segment of which no keeper stores anything, so later segments can go too. It never covers a store the keeper opens\n\
later, and a store that answers is never taken for destroyed. A keeper that refused its disk keeps the old data under\n\
refused-<number> in its data directory: delete that first, or the statement is false. Run it with the operator's register grants.\n\
ended-node-logs gives up for good what the logs of the ended node NODE still held, with a statement of what may be\n\
missing: the incidents of reads that a declared loss took back. A node of the pool then ends these logs as far as it can and\n\
forgets them, also where a claim is open or the keepers are gone. It is refused while the node is a member. Run it only\n\
after an incident names the node, with the operator's register grants.\n\
destroyed-region records for good that everything the lost cell CELL stored is destroyed: its objects, its recovery\n\
images in every region, its log on the keepers and the keys of each. DATABASE is a database of this cell whose family was\n\
imported by the declared loss UUID. Every erase of a family imported by that loss waits for it, and RTDB cannot check it:\n\
a false statement makes erase receipts false. Control signs it. A second loss needs a statement of its own.\n\
The lost cell can hold commits above its certified cut that nobody else has, and a legal hold may cover them. Let the owner of\n\
the legal holds decide BEFORE you destroy anything, and give that decision: none-stand with the SHA-256 of its list of\n\
readings and the time of the earliest, released with the SHA-256 of the signed release, or no-installation. While a hold\n\
stands, or nobody can tell, destroy nothing and record nothing: only this statement waits.\n\
release-import frees the database --source of the lost cell CELL from an import into this cell that can never end, because the\n\
id --db-id was spent before the import bore it. The source can then be imported under another id. Run it when an import answers\n\
that its id is spent, and while no import of the source runs. It changes nothing while the id can still be born, once the\n\
witness of the lost cell names a replacement for the source, and when either cannot be read. It prints what it looked at.\n\
bind-pool-domain binds the pool to the storage domain of the deployment in FILE. The first pool of a domain also binds the\n\
names of its object store and both key stores, once for all pools of the domain. A process whose document names others does\n\
not start. An edit of a document never changes the binding.\n\
move-domain-media gives a storage domain other media. Do this in order: stop automatic restarts and scaling of every\n\
pool of the domain; stop every process of those pools; copy each object and each key of both key stores under its own name;\n\
run no due-signing-key for these pools from the copy on, because its key would be in the old stores alone; give\n\
the keepers the new key stores, which this command does not do; run the command, with --from the old document and\n\
--config the new one; start the pools with the new document. Run one move of a domain at a time: a stalled second call can\n\
bind the new media after another call gave the domain the old ones back. It finds every pool that is bound to the domain itself. It refuses while\n\
a process of one of them is advertised (settle_member states the end of a lapsed one), and then leaves the old media bound.\n\
That every process ended is observed from its member record and the operator's statements, not proved. If the command stops\n\
halfway, also when it cannot list the pools, the domain has no media and none of its processes starts: only the same command\n\
gives it media again. It does not check the copy. A pool whose signing key the copy lacks takes a new one: run\n\
due-signing-key with the new document and the next version.\n\
On AWS, run both commands under the home control role. move-domain-media deletes the record of the old media, which that role\n\
may do only while the cell's Terraform input allow_domain_rebind is true. Without it the command is refused and changes\n\
nothing. Set the input to false again after.\n\
pool-domains reads each requested pool's binding and prints the cell's node_pools Terraform input as JSON.\n\
head-look reads the head of one database in the registers bucket, head/<domain>/<hh>/<id>, with the AWS credentials of its\n\
own environment (RTDB_AWS_CREDENTIALS, RTDB_AWS_HTTPS_ORIGINS, RTDB_AWS_HTTPS_CA_PEM). It asks no pool and no node, so it is\n\
the second look that a signed end (Cell/DatabaseEnd) requires before anything is deleted. Name the head version and the\n\
position of the statement. It prints JSON and exits with 0 only if the database ended there. Every other code means: delete\n\
nothing. 10 the database lives, 11 the id was retired before any birth, 12 it ended at another version or position,\n\
13 the head could not be read, which says nothing, also for a missing object, 1 the command itself failed. It needs only\n\
s3:GetObject on that key.\n\
birth-look reads the same object with the same credentials and right, and prints the birth of the database as its first\n\
writer signed it, and nothing else of the head: birth_evidence is the message rtdb.cell.v1.BirthEvidence in hexadecimal. It\n\
names the parent of a fork with its cut and time, the feed key and the statement of the creator, and is meant for the operator\n\
only: don't hand it on. It holds a salted digest of the audience and not the salt, so no guess can be tested with it. It\n\
serves an operator of the storage domain who doesn't own the database. Check the signing keys before you rely on it. It exits\n\
with 0 only for a signed birth, 10 no writer has signed one yet, 11 the id was retired before any birth, 13 the birth could\n\
not be read, which says nothing, 1 the command itself failed.\n\
The edge serves one TLS port (5432 in the cell Terraform deployment). Offer exactly one ALPN.\n\
For pgwire use direct TLS (sslnegotiation=direct, ALPN postgresql) and name the pool by SNI.\n\
The edge splices to a member's advertised client front (default 6432).\n\
For gRPC and Flight SQL use ALPN h2 on the same edge port, a client certificate and a pool target per RPC.\n";

const OPERATOR_FLAGS: &[&str] = &["trust", "identity-url", "identity-ca", "certificate", "private-key"];

const COMMAND_SPECS: &[(&str, &[&str], bool)] = &[
    ("help", &[], false),
    ("--help", &[], false),
    ("-h", &[], false),
    ("run", &["config", "ready-file", "parent-stdin"], false),
    ("admin", &["control", "request"], true),
    ("members", &["control"], true),
    ("move", &["control", "pool", "node", "db-id", "to"], true),
    ("drain", &["control", "pool", "node"], true),
    ("grant-root show", &["control"], true),
    ("grant-root register", &["control", "version", "root", "rule", "ceiling"], true),
    ("grant-root widen", &["control", "version", "root", "ceiling"], true),
    ("grant-root remove", &["control", "version", "root"], true),
    ("store-admission show", &["control"], true),
    ("store-admission set", &["control", "expected-generation", "revisions"], true),
    ("due-signing-key", &["config", "cell", "pool", "version"], false),
    ("destroyed-keeper-store", &["config", "cell", "keeper", "store", "statement"], false),
    ("ended-node-logs", &["config", "cell", "pool", "node", "statement"], false),
    ("destroyed-region", &["control", "db-id", "lost-cell", "loss", "statement", "holds", "readings", "read-micros", "release"], true),
    ("release-import", &["control", "lost-cell", "loss", "source", "db-id"], true),
    ("bind-pool-domain", &["config", "pool"], false),
    ("move-domain-media", &["config", "from"], false),
    ("pool-domains", &["config", "pools"], false),
    ("head-look", &["bucket", "region", "cell", "domain", "db-id", "head-version", "position"], false),
    ("birth-look", &["bucket", "region", "cell", "domain", "db-id"], false),
];

fn command_spec(command: &str) -> Option<(&'static [&'static str], bool)> {
    COMMAND_SPECS.iter().find(|(name, _, _)| *name == command).map(|(_, own, operator)| (*own, *operator))
}

pub(crate) struct Arguments {
    flags: BTreeMap<String, Option<String>>,
}

pub(crate) fn help() -> String {
    HELP.to_owned()
}

impl Arguments {
    pub(crate) fn parse(command: &str, arguments: &[String]) -> Result<Self> {
        let Some((own, operator)) = command_spec(command) else {
            return Err(usage(format!("Unknown command {command}")));
        };
        let mut flags = BTreeMap::new();
        let mut iterator = arguments.iter().peekable();
        while let Some(flag) = iterator.next() {
            let name = flag.strip_prefix("--").ok_or_else(|| usage(format!("Unexpected argument {flag}")))?;
            if !rtdb_cli::cli_step::option_admitted(own.contains(&name), operator, OPERATOR_FLAGS.contains(&name)) {
                return Err(usage(format!("Unknown {command} option {flag}")));
            }
            let (has_next, next_is_flag) = match iterator.peek() {
                Some(next) => (true, next.starts_with("--")),
                None => (false, false),
            };
            let value = if rtdb_cli::cli_step::flag_takes_value(has_next, next_is_flag) { iterator.next().cloned() } else { None };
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



    /// The configuration document `--config` names, resolving `SecretRef::Env` fields against the process environment.
    pub(crate) fn config(&self) -> Result<rtdb_deploy::config::Config> { self.document("config") }

    /// The configuration document that `flag` names.
    pub(crate) fn document(&self, flag: &str) -> Result<rtdb_deploy::config::Config> {
        let path = self.required(flag)?;
        let environment = rtdb_deploy::secret::Environment::from_process();
        rtdb_deploy::config::Config::decode_with_environment(&std::fs::read_to_string(path).map_err(io)?, &environment)
    }

    /// An operator's trust anchors and identity: `--trust`, and `--identity-url` or `--certificate` with
    /// `--private-key`.
    pub(crate) fn operator(&self) -> Result<(PathBuf, IdentitySource)> {
        let trust = PathBuf::from(self.required("trust")?);
        let source = if rtdb_cli::cli_step::operator_uses_issuer(self.optional("identity-url").is_some()) {
            IdentitySource::Issued {
                url: self.required("identity-url")?.to_owned(),
                ca_certificate: std::fs::read_to_string(self.required("identity-ca")?).map_err(io)?,
            }
        } else {
            IdentitySource::Certificate(CertificateFiles {
                certificate: self.required("certificate")?.into(),
                private_key: self.required("private-key")?.into(),
            })
        };
        Ok((trust, source))
    }
}

pub(crate) fn usage(message: String) -> Anomaly { Anomaly::from_code(crate::errors::USAGE, format!("{message}\n\n{}", help())) }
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
    fn a_retired_follower_flag_is_refused_by_name_with_no_alias() {
        for command in ["run", "admin", "move", "drain"] {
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
        let (trust, source) = parsed("drain", &["--trust", "/t.pem", "--identity-url", "https://issuer", "--identity-ca", ca_file, "--control", "a:1", "--pool", "orders", "--node", "00000000-0000-4000-8000-000000000001"]).unwrap().operator().unwrap();
        assert_eq!((trust, source), (PathBuf::from("/t.pem"), IdentitySource::Issued {
            url: "https://issuer".into(), ca_certificate: include_str!("../Cargo.toml").into(),
        }));
        let fixed = parsed("move", &["--trust", "/t.pem", "--certificate", "/c.pem", "--private-key", "/k.der"]).unwrap().operator().unwrap().1;
        assert_eq!(fixed, IdentitySource::Certificate(CertificateFiles { certificate: "/c.pem".into(), private_key: "/k.der".into() }));
        assert!(parsed("move", &["--trust", "/t.pem"]).unwrap().operator().is_err());
    }

    #[test]
    fn a_look_at_a_head_takes_no_configuration_and_no_operator() {
        let look = ["--bucket", "b", "--region", "eu-west-1", "--cell", "c", "--domain", "d", "--db-id", "00000000-0000-4000-8000-000000000001"];
        assert!(!parsed("head-look", &look).unwrap().present("position"));
        assert_eq!(parsed("head-look", &["--position", "7"]).unwrap().required_number::<u64>("position").unwrap(), 7);
        assert!(parsed("head-look", &["--position"]).unwrap().required_number::<u64>("position").is_err(), "a flag without its number is refused");
        for flag in ["--config", "--trust", "--control", "--pool"] {
            assert!(parsed("head-look", &[flag, "x"]).is_err(), "{flag}");
            assert!(parsed("birth-look", &[flag, "x"]).is_err(), "{flag}");
        }
        assert!(parsed("birth-look", &look).unwrap().present("db-id"));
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
