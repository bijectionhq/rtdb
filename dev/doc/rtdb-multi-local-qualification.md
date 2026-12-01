# Local Multi qualification

Historical design and qualification record.
The current deployment contract is [RTDB Multi on the writer-driven journal](rtdb-multi-writer-driven.md).

Use the selected prebuilt `rtdb` with the `multi` feature and the corresponding `bijection-backend`.
The fixture uses the native Multi engine with three durable loopback Logkeeper keepers, a filesystem object store and local generation keys.
It serves the `xtdb` attachment over password-authenticated Flight on IPv4 loopback.

## Start RTDB

Set `RTDB`, `BIJECTION_BACKEND` and `LOGKEEPER` to the absolute paths of the binaries.
Use a Logkeeper CLI with the `stream` and `testing` features and support for `dev --timed`, so its enrolled keepers can attest the serving writer's clock.
Run the following in a disposable shell with OpenSSL, Python and `jq`.

```bash
set -e
umask 077
work=$(mktemp -d)
tls="$work/tls"
mkdir "$tls" "$work/bijection" "$work/bijection-keys"
id=$(python3 -c 'import uuid; print(uuid.uuid4())')
assignment=$(python3 -c 'import uuid; print(uuid.uuid4())')

"$LOGKEEPER" dev --timed --keepers 3 --dir "$work/keepers" --principal urn:logkeeper:client:rtdb \
  >"$work/journal.url" 2>"$work/logkeeper.log" &
keepers_pid=$!
for attempt in $(seq 1 100); do
  test -s "$work/journal.url" && break
  kill -0 "$keepers_pid" || { cat "$work/logkeeper.log" >&2; exit 1; }
  sleep 0.1
done
test -s "$work/journal.url"
journal="$work/journal.json"
jq -n --arg url "$(cat "$work/journal.url")" \
  '{url: $url, anchor: "keepers/anchor", tls_dir: "keepers/clients/rtdb"}' >"$journal"
"$RTDB" multi-journal init --journal "$journal"

cat >"$tls/ca.cnf" <<'EOF'
[req]
distinguished_name = dn
x509_extensions = ca
[dn]
[ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
EOF
cat >"$tls/server.ext" <<'EOF'
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = IP:127.0.0.1
EOF
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 2 \
  -config "$tls/ca.cnf" -subj /CN=RTDB-local-qualification-CA \
  -keyout "$tls/ca.key" -out "$tls/ca.pem"
openssl req -new -newkey rsa:2048 -nodes -subj /CN=RTDB-local-qualification \
  -keyout "$tls/key.pem" -out "$tls/server.csr"
openssl x509 -req -sha256 -days 2 -in "$tls/server.csr" -CA "$tls/ca.pem" \
  -CAkey "$tls/ca.key" -CAcreateserial -extfile "$tls/server.ext" \
  -out "$tls/certificate.pem"
printf '%s' "$(openssl rand -hex 32)" >"$tls/password"

"$RTDB" dev --multi --multi-journal "$journal" --data "$work/rtdb" --multi-tls-dir "$tls" \
  --incarnation "$id" --flight-sql-port 0 >"$work/rtdb-ready.json" 2>"$work/rtdb.log" &
rtdb_pid=$!
```

The TLS directory contains the leaf PEM and any intermediates in `certificate.pem`, the PEM key in `key.pem`, and exactly 64 hexadecimal bytes in `password`.
On Unix the three input files must be private regular files.
The development data directory retains the chosen UUID in `database-id` and refuses a different UUID on reopen.

Wait for a complete JSON line on stdout while the RTDB process is alive.
The readiness line reports the ordered writer epoch after the catalog confirms the exact registration and the local listener's attachment has the expected UUID.
The `RTDB listeners bound` line on stderr reports socket allocation.

```bash
for attempt in $(seq 1 600); do
  kill -0 "$rtdb_pid" || { cat "$work/rtdb.log" >&2; exit 1; }
  if jq -e --arg id "$id" \
    '.database == "xtdb" and .incarnation == $id and .writer_epoch > 0 and
     (.native_flight_url | test("^https://127[.]0[.]0[.]1:[1-9][0-9]{0,4}$"))' \
    "$work/rtdb-ready.json" >/dev/null 2>&1 && [ -s "$work/rtdb-ready.json" ]; then
    break
  fi
  sleep 0.1
done
flight=$(jq -er --arg id "$id" \
  'select(.database == "xtdb" and .incarnation == $id and .writer_epoch > 0) |
   .native_flight_url | select(test("^https://127[.]0[.]0[.]1:[1-9][0-9]{0,4}$"))' \
  "$work/rtdb-ready.json") || { cat "$work/rtdb.log" >&2; exit 1; }
flight_port=${flight##*:}
python3 - "$tls/ca.pem" "$flight_port" <<'PY'
import socket
import ssl
import sys

context = ssl.create_default_context(cafile=sys.argv[1])
context.set_alpn_protocols(["h2"])
with socket.create_connection(("127.0.0.1", int(sys.argv[2])), timeout=5) as tcp:
    with context.wrap_socket(tcp, server_hostname="127.0.0.1") as tls:
        if tls.selected_alpn_protocol() != "h2":
            raise RuntimeError("Flight did not negotiate HTTP/2")
PY
```

## Start Bijection

Choose unused loopback API and site ports.
The binding's `instance` matches `--instance-name` and its `database` selects `xtdb`.
Bijection's native Original path uses `native_flight_url` for startup and requires the legacy `host` and positive `port` fields in the binding shape.
For this Flight-only fixture, those fields identify the same loopback endpoint.
Keep the optional `BIJECTION_RTDB_ORIGINAL_CUSTODY_PROVIDER` unset for the fresh clear Root startup case.

```bash
instance=multi-local-qualification
api_port=3210
site_port=3211
jq -n --arg instance "$instance" --arg id "$id" --arg assignment "$assignment" \
  --arg flight "$flight" --argjson port "$flight_port" \
  --rawfile password "$tls/password" --rawfile ca "$tls/ca.pem" \
  '{instance: $instance, incarnation: $id, placement_epoch: 1,
    placement_assignment: $assignment, host: "127.0.0.1", port: $port,
    database: "xtdb", user: "xtdb", password: $password,
    ca_certificate: $ca, native_flight_url: $flight}' >"$work/binding.json"

unset BIJECTION_PERSISTENCE_NAME BIJECTION_RTDB_ORIGINAL_CUSTODY_PROVIDER
BIJECTION_INSTANCE_SECRET=$(openssl rand -hex 32)
BIJECTION_ENGINE_CUSTODY_SECRET=$(openssl rand -hex 32)
export BIJECTION_INSTANCE_SECRET BIJECTION_ENGINE_CUSTODY_SECRET
"$BIJECTION_BACKEND" --self-hosted-egress --local-development \
  --interface 127.0.0.1 --port "$api_port" --site-proxy-port "$site_port" \
  --instance-name "$instance" --rtdb-binding "$work/binding.json" \
  --rtdb-incarnation "$id" --local-storage "$work/bijection" \
  --protected-key-directory "$work/bijection-keys"
```

From a second terminal, check that `curl --fail --silent --show-error http://127.0.0.1:3210/instance_name` returns `multi-local-qualification`.
Use the chosen API port if it differs.
The backend binds HTTP after it authenticates the native Original, validates the incarnation in the returned v1 Basis, applies or reopens the Root writer claim, and completes the held startup reads.
An `rtdb/no-writer` result means the residence could not establish writer authority for the operation.
`rtdb.store/writer-prefix-unsettled` reports the specific journal settlement check that failed after the writer acquired a lease.
An ordered hold also reports `rtdb/erasure-pending` when an erase is awaiting durable key retirement.
Native Flight preserves these codes in the typed error metadata.
Stop the backend with Ctrl-C, then use `kill -TERM "$rtdb_pid"` and `wait "$rtdb_pid"` in the launch shell. Stop the keepers with `kill -TERM "$keepers_pid"` when the journal is no longer needed.

## Qualification cases

- Check that a blank Multi fixture reaches the Bijection HTTP route on first start.
  This exercises declaration acceptance, fresh Root writes, the retained writer receipt and the subsequent read of the installed Root.
- On a separate attempt give Bijection a different UUID in both the JSON binding and `--rtdb-incarnation` while keeping the correct Flight endpoint and credentials.
  Expect the remote Basis check to refuse before HTTP starts.
- Repeat with the exact UUID and an incorrect password, an untrusted CA, and a trusted certificate whose SAN omits `127.0.0.1`.
  Expect each attempt to refuse before HTTP starts.
- Reuse the Multi data directory with a different `--incarnation` and check that RTDB exits before publishing readiness.
  Preserve the original UUID, launch inputs and Bijection storage when checking the retained installation on restart.

The Bijection transport cases `startup_catalog_checks_only_after_declaration_acceptance` and `original_receipt_survives_a_lost_or_incomplete_reply` cover the declaration and receipt edges separately under `native_store_runtime --lib rtdb::flight_v1`.

## Protected Original custody profile

Start a separate Multi process with the password-authenticated `xtdb` profile, its own data directory and the Bijection Original custody provider mounted.

```bash
"$RTDB" dev --multi --multi-journal "$journal" --data "$data" --multi-tls-dir "$tls" \
  --incarnation "$id" --custody-provider-config "$providers" --flight-sql-port 0
```

Use the Original provider YAML and bearer environment projection used by the standalone launcher. The private YAML file has a 64 KiB limit and must specify one provider for database `xtdb` and the exact launch incarnation. Its optional `owner` must be `xtdb`. For a locally issued provider certificate, put the PEM CA bundle in the provider entry's `caCertificate` field. RTDB uses that bundle for provider HTTPS and verifies the provider hostname or IP SAN. The Flight TLS inputs remain separate from provider HTTPS.

For Bijection, set `BIJECTION_RTDB_ORIGINAL_CUSTODY_PROVIDER` to its private provider JSON and use the same provider endpoint, bearer, signing public key, exact authority and prepared writer claim. Use a live supervisor that can prove positive producer exit for the restart cases.

Check startup rejects a provider configured for another incarnation or owner. Exercise missing placement and missing or mismatched response evidence over both HTTP versions. Exercise an admitted response racing a family fence, then recover the exact reservation through positive response closure while the supervisor retains the original producer exit.

## Separate OIDC Create and UserList profiles

Start two processes with separate fresh data directories and bootstrap UUIDs.
Pass a private UTF-8 YAML file of at most 128 KiB to each process.

```bash
"$RTDB" dev --multi --multi-journal "$journal" --data "$data" --multi-tls-dir "$tls" \
  --incarnation "$bootstrap_id" --multi-authn "$profile" --flight-sql-port 0
```

The TLS directory supplies `certificate.pem` and `key.pem`.
Each process uses the private Flight CA that issued its IP-SAN certificate.
In this profile the YAML supplies the authenticator.

For exact Create, configure the issuer and audience of the dedicated fixture.

```yaml
authn: !OpenIdConnect
  issuerUrl: https://127.0.0.1:7777
  issuerCaCertificate: !Env RTDB_FIXTURE_ISSUER_CA
  clientId: rtdb
  clientSecret: !Env RTDB_FIXTURE_OIDC_SECRET
  workloadGrants:
    audience: local-create
    clientIdPrefix: managed-
  rules:
    - method: CLIENT_CREDENTIALS
```

The issuer CA variable contains PEM text.
Wait for the normal JSON line confirming `xtdb`, the bootstrap UUID and a positive writer epoch.
Choose an unused database name other than `xtdb` and a different nonzero UUID for the exact Create request and its version 1 grant.
The catalog reserves that pair on first Create.
Use `Authorization: Client <base64(client_id:client_secret)>` and check both reply fields.
If the call sets `x-xtdb-database`, use the grant's target name.
See [Managed workload grants](rtdb-managed-workload-grants.adoc) for the issuer wire contract.
Use the correct Flight CA when varying the issuer CA or issuer hostname.

For the fixed-scope bridge, configure each principal with explicit database grants and use Basic credentials against that separate process.

```yaml
authn: !UserList
  users:
    placement: !Argon2id 'PLACEMENT_HASH'
    conductor: !Argon2id 'CONDUCTOR_HASH'
  grants:
    placement:
      xtdb: READ_WRITE
    conductor:
      xtdb: READ_WRITE
  rules:
    - method: PASSWORD
```

Replace the placeholders with hashes from `rtdb hash-password` fed on stdin.
Use the bootstrap UUID as the exact bridge attachment when granting access to `xtdb`.
For a different bridge target, use its name in the grants and add a dedicated password principal with an empty database grant mapping and top-level `deploymentCreatePrincipals: [seed]`.
That principal can seed the bridge with an explicit name and UUID through the existing Create action.
The profile rejects wildcard database grants and requires a grant mapping for each UserList principal.

## Combined OIDC Create and assignment profile

Use a third, independent native Multi process with a fresh data directory and bootstrap UUID.
Keep the separate OIDC Create and fixed UserList runs as independent evidence.
Reuse the loopback Flight certificate and readiness procedure above with a fresh Flight TLS directory.
Keep all YAML, keys, credential responses and attempt exports in owner-only files in the disposable directory.

Use two separate loopback HTTPS OIDC origins with different issuing CAs and leaf IP SANs.
The sample addresses allow the Bijection Create fixture to keep its existing `127.0.0.3:443` OIDC listener and put assignment OIDC on `127.0.0.4:443`.
Bind only addresses available in the isolated qualification environment.
Use the OIDC server CA for each issuer's discovery, token and UserInfo requests.
The acquisition listeners' mTLS roots and the RTDB Flight CA have their own inputs.

```yaml
authn: !ManagedWorkloadOidc
  create:
    issuerUrl: https://127.0.0.3/
    issuerCaCertificate: !Env RTDB_LOCAL_CREATE_OIDC_CA
    audience: local-rtdb-create
    clientIdPrefix: local-create-
  assignment:
    issuerUrl: https://127.0.0.4/
    issuerCaCertificate: !Env RTDB_LOCAL_ASSIGNMENT_OIDC_CA
    audience: local-rtdb-assignment
    clientIdPrefix: local-assignment-
    authorityPoint:
      relation: public.app_installation
      rowId: authority
      validAtMicros: 0
```

Match each audience and prefix to its issuer and use the same serialized issuer URL as its receipt identity.
`public.app_installation` is the generic RTDB fixture point on `main`.
For an existing application Original, configure the application's exact registered authority point.

```bash
RTDB_LOCAL_CREATE_OIDC_CA=$(cat "$work/create-oidc-ca.pem") \
RTDB_LOCAL_ASSIGNMENT_OIDC_CA=$(cat "$work/assignment-oidc-ca.pem") \
  "$RTDB" dev --multi --multi-journal "$journal" --data "$work/rtdb-combined" --multi-tls-dir "$combined_tls" \
  --incarnation "$combined_bootstrap_id" --multi-authn "$work/combined.yaml" \
  --flight-sql-port 0 >"$work/combined.ready" 2>"$work/combined.stderr" &
combined_pid=$!
```

Start both issuers before RTDB discovers them.
Verify readiness against `combined_bootstrap_id` and verify Flight TLS against `combined_tls/ca.pem` as above.
Use the endpoint from this readiness record for both workload calls.
In separate fresh startups, replace one configured OIDC CA at a time with the other CA and require startup to fail before Flight readiness.

The Bijection harness `crates/cell_management/qualification/local-rtdb.sh` and `rtdb_admin::qualification::durable_create_oidc` provide the separate real Create and UserList fixtures.
Reuse the real Create harness's enrolled cell identity and accepted durable INSTALL for the v1 acquisition.
Hold that INSTALL while exercising its current grant.
Prepare the v2 case on an exact ready Original in the combined Multi process with an empty authority point, a separately admitted installation and its live reserved first target.
Separate deployment names and UUIDs let both grants stay valid if placement preparation requires completion of the other INSTALL.
Provision the assignment target first with its own accepted INSTALL and exact Create grant, then retain its admitted installation and placement intent.
The v2 issuer must revalidate the stamped first placement intent, matching installation digest, placement epoch 1, assignment, holder and target before issuing the exact `advance-placement` grant with empty predecessor.
Acquire through the issuer's separate private mTLS listener using its enrolled placement-controller leaf for that catalog history.
Use the retained original Advance protobuf body from `PreparedSubmission.body` in the stamped attempt record and pause its automatic submission until the probe runs.
The Bijection runtime retains the exact body before the acquisition call and uses the same namespace and key for submission.
The separate Bijection harness currently has no combined first-placement fixture that prepares this evidence and pauses the submission.

After preparing both authorities, save the complete Create acquisition response as `create-credential.json` and the version 2 delivery as `assignment-credential.json`.
Preserve the v2 delivery's `issuer`, `sub`, grant ID and scope.
Write the retained protobuf body bytes as `first-advance.pb` without re-encoding it.
Write a private `combined-fixture.json` beside those files with the actual Flight socket and the Flight CA path.

```json
{
  "flight_address": "127.0.0.1:32123",
  "flight_ca": "combined-tls/ca.pem",
  "create_credential": "create-credential.json",
  "assignment_credential": "assignment-credential.json",
  "frozen_advance_body": "first-advance.pb"
}
```

Use the matching prebuilt `rtdb-flight-sql` `flight` integration test executable with Multi support.
This ignored probe uses the existing Flight fixture client and requires a private manifest.

```bash
RTDB_COMBINED_WORKLOAD_FIXTURE="$work/combined-fixture.json" "$RTDB_FLIGHT_TEST" \
  v1_contract::managed_workload_qualification::combined_local_workload_oidc_exact_roles \
  --exact --ignored
```

Require one passed probe from the executable.
The Create credential confirms the exact reserved name and UUID and receives `PermissionDenied` for the typed Advance action.
The assignment credential receives `PermissionDenied` for Create of its own exact deployment and a fresh `Then` for the frozen first Advance with the expected receipt namespace, key and database incarnation.
Both rejections follow successful `Client` handshakes and present the database of the credential being checked.
Retain the accepted INSTALL, the stamped v2 first intent and attempt, the exact source revisions and the probe result as separate evidence.

## Durable keeper qualification

Use the rooted journal from the startup instructions and run the Flight benchmark after the writer announces readiness. Convert the verified Flight URL to the `grpc+tls://` scheme expected by the benchmark driver.

```bash
python3 rust/bench/v1_transact_commits.py "$output" --clients 32 \
  --endpoint "grpc+tls://${flight#https://}" --database xtdb --user xtdb \
  --password-file "$tls/password" --ca-file "$tls/ca.pem"
```

Record the selected keeper limits and storage layout with the comparison. The three local processes have separate durable journals and share the test host. Keep the journal binding and its keeper data together when restarting the fixture.

## Certified timed original StreamJournal

Use the [native receiver installation](rtdb-native-runtime.adoc#funded-decision-clock-receiver) and mount the matching commissioned original-clock authority on each keeper. The journal's signed history authenticates the keeper attestation keys. Write the single top-level `fundedReceiverClock` mapping to a private YAML file, then add `--multi-receiver-clock "$receiver_profile"` to the local TLS command with that commissioned journal binding.

Use the exact original database incarnation for the receiver binding and keep the receiver socket and keeper clocks on the same commissioned scale. The RTDB adapter checks the journal, original stream, epoch, LSN, sealed-payload digest, exclusive cutoff and certificate digest in the returned proof before the fold applies effects.

For a loopback cell with several installations, run `python3 rust/bench/v1_timed_original_fixture.py initialize "$clock_mount" --fleet --keeper "$keeper_1" --keeper "$keeper_2" --keeper "$keeper_3"` with current signed Logkeeper configurations.
Start the three keepers using the generated copies and run `python3 rust/bench/v1_timed_original_fixture.py serve "$clock_mount"`.
Load the generated `fundedReceiverClockFleet` profile into the placed worker configuration alongside its private Flight TLS identity and Kernel principal.
After each hosted installation returns its active binding, run `python3 rust/bench/v1_timed_original_fixture.py commission "$clock_mount" --deployment "$installation" --source "$incarnation"` before opening the writer.
The fixture updates the mounted files while the clock service is running.
The fixture uses local processes and per-sample disk persistence, so its measurements qualify the bindings and protocol on loopback.

Run the signed journal regressions from `rust/`.

```bash
cargo test --locked -p rtdb-server --features multi --lib \
  signed_funding_preserves_original_evidence_and_respects_activation
cargo test --locked -p rtdb-server --features multi --lib \
  timed_store_orders_kernel_authorization_before_exact_effect
```

The first regression verifies that the signed original evidence survives replacement of the writer and that a commissioned database refuses generic funded dispatch before consulting the clock or appending to the application journal.
The second exercises kernel authorization and the exact timed Store effect through the signed journal.

Qualify the installed profile and the standalone deployment with these cases.

- With the certified receiver and timed journal installed, verify that the legacy funded features are absent from RTDB v1 capabilities and a fresh `OfferDecisionClock` returns `Unavailable` with `rtdb/funding-kernel-unavailable`.
- Send a legacy funded transaction and verify that the receiver sample sequence and journal head stay at their previous positions.
- Confirm that literal `Window` and ordinary Store reads and writes remain available. Exercise the Store's ordered clock slot independently of live funded admission.
- Verify keyed `TxStatus` for a retained committed receipt before and after takeover and checkpoint recovery.
  Verify that a legacy DecisionClock consume returns `rtdb/funding-kernel-unavailable`.
- Replay an earlier receiver challenge reply, stall an exchange, and regress the receiver's durable lineage after authority replacement. The verifier requires a fresh signed observation that advances the installed lineage.
- Recover proof after keeper restart and successor sealing with a distinct writer. Compare the exact original proof before and after takeover and verify that a current-quorum copy cannot satisfy it.

These cases require the actual receiver and keeper mounts and remain pending local qualification.

## Cell residency under replay load

Use the Multi, server and keeper fixture binaries from one locked Cargo build and the same loopback dependencies as the gateway recovery drill.

```sh
python3 rust/bench/local_cell_scalability.py --target-dir rust/target \
  --output /tmp/rtdb-residency-evidence --parked 0 8 32 \
  --writes-per-second 20 --samples 100 --wake-burst 4
```

Each population uses the same foreground commit schedule.
The runner admits real signed installations, writes a checkpoint and a later acknowledged row to the wake cohort, and waits for every cohort member to release its holder.
The steady phase writes to the foreground installation alone.
The wake phase starts the same foreground load concurrently with reads that require those parked installations to recover their acknowledged rows.
The report includes the sample counts, median and p99 latency, as well as directory file bytes and total local keeper fixture file bytes at each population.
It records commit and wake failures separately and keeps every scheduled attempt in the totals.
Scheduled-start latency includes load-generator backlog that a closed-loop service time would hide.
File sizes include the journal history accumulated by the earlier phases.
The numbers describe the local RTDB storage path and its build profile.

## Planned cell moves

Build the two gateways and both fixtures from the same locked revision.

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml \
  -p rtdb-server -p rtdb-multi -p rtdb-journal-logkeeper \
  --features rtdb-server/backup-object-holds,rtdb-journal-logkeeper/testing \
  --bin rtdb --bin rtdb-multi \
  --example recovery-keeper-fixture --example recovery-attachment-fixture
python3 rust/bench/local_planned_moves.py --target-dir rust/target/release \
  --object-store-scratch /path/to/local/scratch --output /tmp/rtdb-planned-moves
```

The independent-custody case uses separate journal, object storage and key vaults for the two cells.
It checks the capacity gate through the installer, repeats pre-staging in a fresh process, and verifies the physical provider versions held at the exact sealed cut.
It reads every acknowledged source row from the successor through Flight.
The reachable case discards the source drain reply and retries against the same publication.
The independent-custody expiry case kills the source node with a residence still registered and measures the residual publication wait.
The `independent-custody-broker-restart` case also kills the broker after the permanent source seal and object hold acquisition.
The replacement broker reuses that cut, candidate, charged standby and provider inventory.
It proves grant expiry using the deadline attested by the activation quorum or a conservative elapsed wait when that clock evidence is unavailable.
The report for the operator-driven independent-custody cases records the seal, final stage, custody checks, publication, destination opening and first successor write relative to freeze.
The unattended cases use the destination reaper for seal, final installation and publication after the operator freezes the source.
They verify signed drain with a reachable source reaper, restart that reaper after it fences a still-registered residence, and verify expiry with the source holder killed and no source reaper running.
They record the time from queuing the notification to fencing source enrollment separately from cutover time.
The same-domain cases race the source park with the destination move and record the signed census and drain timings.
One case keeps the source holder reachable and the other stops it before the move.
Select an individual case with `--case`.
The fixed-write-count unattended cases are `unattended-source-release`, `unattended-source-restart` and `unattended-source-expiry`.
The `unattended-prepared-replay` and `unattended-prepared-replay-restart` cases hold the write tail small while growing the prepared base from one to 65 acknowledged writes.
They assert the exact number of records applied after the base and verify retention of the prepared provider version.
They measure pre-staged history bytes, the encoded seal certificate and the final suffix proof separately.
They also report the prepared transaction image and sealed tail package sizes.
They verify that publication holds the exact prepared checkpoint object version and report checkpoint read bytes and restore root write bytes from fence through the first successor acknowledgement.
They count successful metadata-only custody checks and identify checkpoint reads by the serving node separately.
Both verify historical inclusions on either side of the prepared cut using the two held versions after the original journal loses quorum.
The prepared cases wait for the reaper and serving member to verify the exact prepared base while source grants remain open.
Both cases require zero full checkpoint reads and zero full prepared folds between freeze and the first successor write.
The source's ordinary SQL readback matches the restored successor's readback after accounting for its new write.
The restart case kills the warmed reaper and node after the source seal and before final staging.
It kills the replacement node again after publication, withdraws source quorum and the source vault, and opens a fresh writer from destination custody.
The successor reads a prepared point and scans the exact prepared historical cut before replaying a pre-staged receipt and acknowledging a guarded write.
It checks the point's rebased written basis, the certified tail, the archived receipt identity and the new write through SQL.
It then requests an older cut to force a full recovery and compares the resulting SQL readback.
The report gives first-query latency and tracked run reads independently of handoff time.
The SQL readback lists the selected point page ordinals, their requested columns, and the sealed ranges returned by the prepared object's backing store.
The drill requires zero full writer checkpoint reads and folds until full recovery is requested.
The report includes the catalog and selected writer-page bytes for the reaper and serving node.
Both prepared reports record freeze to queue pickup and seal, final staging, signed publication and directory rearming, and placement readiness to the first Flight acknowledgement.
The restart report also records cold writer startup to the first acknowledgement with source custody withdrawn.
The `unattended-concurrent-custody` case prepares two deployments on one activation shard and one source-to-destination route.
It pauses the first deployment's object-store legal hold requests and then freezes the second deployment.
The second deployment must publish, record its destination placement and acknowledge a new Flight write while the first still awaits custody.
The first deployment resumes after the gate opens.
The drill verifies that both successors preserve every acknowledged source write and use authenticated writer pages through their first writes.
It records phase timings for each move and counts full checkpoint reads and folds across both cutovers.
The `unattended-saturated-custody` case holds nine deployments on the same recovery shard at their object custody gate before freezing a healthy deployment.
The healthy deployment must acknowledge its first successor write with all nine custody gates still closed.
The case then releases the gates and verifies receipts and readback for all ten successors.
The `durable-prepared-move-restarts` case submits one plan while the source serves continuous writes and exact-basis reads.
It delays standby admission until the source has outgrown the initial budget and requires the reaper to refresh the watermark before pausing source grants.
It kills the destination reaper during the durable admission pause and again at destination custody after the exact source seal.
It starts the final replacement after the pre-freeze deadline and verifies that publication keeps the reserved cut.
The client follows the single signed successor, checks its history for every acknowledged write and measures the time from the first source grant pause to the first successor acknowledgment.
The `durable-prepared-move-expiry` case restarts the reaper after the pre-freeze deadline and requires resumed writes at the original binding and release of standby capacity and staged custody.
It lets the source finish its cooperative drain while the destination reaper is down, so resumption requires a fresh serving residence after cancellation.
The `durable-move-healthy` case measures the source drain, final replay, object custody and directory activation under continuous writes and exact-basis reads.
The continuous load uses one loopback Flight endpoint and switches its upstream after observing the signed successor.
The report includes the last-to-first write acknowledgment gap and destination writer startup phases.
It requires the signed source drain to authorize the fence before the grant window elapses.
Use `--prepared-drain-baseline` with that case to measure the same workload on the grant-window path with the source reaper stopped.
The `durable-move-source-loss` case kills the source node after the exact drain request is queued and verifies grant expiry, one successor and zero lost acknowledgments.
The focused Rust `prepared_source_drain` test holds a real append reply across the pause and checks that an earlier attempt's evidence cannot release the current fence.
The source release case adds a late attachment and trims the source journal, exercising recovery from the newer retained checkpoint.

Run the reader-first upgrade case with a Multi binary whose activation schema predates the grant expiry field.

```sh
python3 rust/bench/local_planned_moves.py --target-dir rust/target/release \
  --object-store-scratch /path/to/local/scratch --output /tmp/rtdb-activation-upgrade \
  --case activation-reader-upgrade --legacy-rtdb /path/to/pre-expiry/rtdb
```

The upgraded writer defaults to the old record shape while the legacy reader is present.
The drill reads the same frozen operation with the legacy and upgraded readers, enables expiry writes, and verifies readback on the upgraded reader.
A legacy probe against the new record demonstrates the upgrade boundary.

Run the scaling profile with at least two prepared history sizes.

```sh
python3 rust/bench/local_planned_moves.py --target-dir rust/target/release \
  --object-store-scratch /path/to/local/scratch --output /tmp/rtdb-cutover-scaling \
  --cold-restart --history-writes 32 --history-writes 512 --history-writes 8192
```

Each run schedules eight writes at ten per second after pre-staging and records the actual send offsets.
The profile measures freeze to first successor acknowledgement, source tail records and ciphertext bytes, destination replay metadata and checkpoint bytes read after freeze, and the compact restore root and tail package sizes.
Every size requires zero full checkpoint image reads and zero full prepared folds between freeze and first write.
The preload reconnects and retries the original transaction key if its Flight session closes during a large history load.
Omit `--cold-restart` to use the destination processes that verified preparation before freeze.

Run the same cold-restart profile with wide rows to check the compact extent independently of the payload.

```sh
python3 rust/bench/local_planned_moves.py --target-dir rust/target/release \
  --object-store-scratch /path/to/local/scratch --output /tmp/rtdb-cutover-wide \
  --cold-restart --history-writes 512 --wide-row-bytes 4096
```

The fixture writes deterministic binary payloads, probes a missing key, and compares a narrow point query with one requesting the payload.
The 512-row case with 4,096-byte payloads requires one compact data range for the narrow point and one additional range of at most two sealed frames when selecting the payload.
It checks the exact prepared and certified-tail payloads and a prepared binary null.
It queries the prepared version after a successor write replaces the payload with null.
It also verifies that a successor delete hides the prepared value before recovering the complete writer state and comparing the exact payload again.

The local `unknown-tail-fence` case stops source quorum after writing past a deliberately stale survivor.
It checks retained rows, status by original idempotency key and read floors, then restores the old keepers.
The drill verifies that both returning voters can read their certified cuts through the old acknowledgements.
It checks that the former gateway refuses a fresh write while the successor accepts one.

```sh
python3 rust/bench/local_gateway_recovery.py --target-dir rust/target --release --no-build \
  --object-store-scratch /path/to/local/scratch --output /tmp/rtdb-unknown-tail \
  --case unknown-tail-fence --rounds 1
```

The `unattended-load` and `unattended-load-broker-restart` cases keep Flight readers and keyed writers running from before pre-stage until after the destination is serving.
They checkpoint the live source after pre-stage and confirm more source writes before freeze.
The live checkpoint drops the seed attachment, and the final installation must exclude its staged provider version from custody.
The source-release, source-restart and source-expiry cases retain the pre-staged attachment and verify that the final custody uses its original provider version alongside the late file and relocation index.
The restart case gates the destination reaper before final installation, restarts the operator broker after the source seal, and resumes the same reaper.
The client follows the signed binding and records each read, write and retry in `client-ledger.jsonl`.
The drill discards one committed source reply and checks that retrying that key in the successor returns the original receipt, with a rebased incarnation.
The successor accepts the original receipt as a read floor and refuses a source basis beyond the certified cut.
The final read checks transaction-time history for missing acknowledgments and duplicate effects.
The comparison reports the longest gap between write acknowledgments, the first correct read of the lost-reply row at the destination, and the first new successor write.
Warm latency uses the pre-freeze p95 of 24 writes and reports the first destination window of 24 new writes that matches it, or null if no window matches.
The `unattended-load-predecessor-retirement` case continues serving on the successor while the drained source releases its slot.
It admits a fresh installation before provider retirement, observes the retired source inventory, and interrupts the source reaper after the directory commits the tombstone and before the signed receipt is published.
The replacement reaper publishes the exact receipt, which the destination can inspect and the source can retry.
The comparison reports the time from settlement request to reusable serving capacity separately from signed custody settlement.

## Gateway recovery under write load

Run the complete loopback exercise on macOS or Linux with Cargo, PyArrow, MinIO, the AWS CLI, and OpenSSL 3 on the local machine.
The command builds the native binaries and keeper fixture, starts a scratch MinIO with Object Lock, and provisions fresh journal clusters and gateways for each case.

```sh
python3 rust/bench/local_gateway_recovery.py --output /tmp/rtdb-recovery-evidence --rounds 2
```

Each round runs connected, lagging, reconnected, below-floor, three operator interruption cases, and five hosted reaper cases in sequence, followed by the five [regional standby cases](rtdb-multi-writer-driven.md#regional-installer).
The runner stops its processes and removes its scratch allocations when it exits.
The output path must be new and retains `comparison.json`, the per-case reports, and the process logs.
Use `--case` to select a case, or `--no-build --target-dir DIR` to use the three already-built executables from a Cargo target directory.
Use `--stall-checkpoint` with `regional-standby-warm-reaper` or `regional-standby-directory-retry` to require acknowledgement while a checkpoint probe is still waiting for its reply.
Use `--object-store-scratch DIR` to place the disposable MinIO data on a local volume with space for Object Lock writes.
The local route hook reuses the public TLS Flight endpoint on the destination after publication.

The interruption cases keep the source, destination, and activation authority running through the operator restart.

- `restart-after-stage` kills the first operator after staging and verifies that a new operator with the same operation ID receives the same stage receipt.
- `restart-after-acquire` also verifies that the new operator obtains the same checkpoint, key hold, and held provider versions.
- `lost-publish-response` forwards the publish request over a private Unix socket and retains the broker's committed reply before killing the operator that is waiting for it.
  The new operator reads the published status, retries publication, and checks that the original reply and publication digest are stable.

Each interruption case verifies a single revision advance and checks the acknowledged rows through the successor gateway.
Its output retains separate logs and timings for the first operator and the restarted operator.

The hosted reaper cases stop the activation broker while the reaper publishes directly to the authority journal.
The reaper receives its route configuration and discovers the operation through durable recovery work in the authority journal.
The driver routes the successor once it verifies the publication and its custody.
The recovery observer independently waits for the destination directory to record the successor revision for checkpoint assessment and for the reaper to acknowledge the work in the authority journal.
The broker restarts on its original socket after the observer sees the acknowledgement, and the driver checks that it observes the same binding.

- `reaper-after-stage` kills the operator after staging and starts the reaper.
- `reaper-after-acquire` also records the verified provider versions before killing the operator.
- `reaper-after-record` holds the first reaper's placement lookup, confirms that the recorded installation is still pending, and kills that reaper before starting its replacement.
- `reaper-after-publication` withholds the reaper's checkpoint assessment request from the directory, verifies that publication is durable and that the assessment is absent, then kills the reaper.
- `reaper-after-checkpoint-assessment` lets the directory commit the assessment and withholds its reply, then verifies the recorded revision and kills the reaper before it can acknowledge the work.

The driver verifies the source cut and the candidate, checks the published provider digest against a new readback, and checks the single revision advance before routing the successor.
The interruption fixtures hold directory activation until this readback completes so that checkpoint maintenance can start afterwards.
In the cases with saved object holds, it checks the exact provider versions against the original readback.
Both post-publication cases compare the signed publication across the reaper restart.
They drain the initial clients and confirm the survivor can read through their last acknowledged write before injecting quorum loss, then restart client load during the outage.
They require every acknowledged write to be present in successor readback.
The report measures elapsed time from confirmed quorum loss to the first successful successor write and to the recovery observer's acknowledgement event on the same host clock.

### Release checkpoint profile

Run the attachment matrix against a disposable local MinIO to profile the signed hosted recovery path in a release build.
This profile varies authenticated checkpoint attachment bytes and the number of files, then verifies the installed hold inventory and publishes the recovered incarnation.

```sh
python3 rust/bench/local_gateway_recovery.py --profile --output /tmp/rtdb-release-recovery-profile
```

The profile uses 1 MiB in one file, 16 MiB in one file, and 16 MiB across 16 files.
Each shape gets a fresh source, destination, and activation cluster.
The comparison records attached bytes, provider object count, and the timed staging, acquisition, and attestation phases for each shape.

### Provisioned deployments

Run the drill against a disposable native Multi database with a stable Flight gateway route, source and destination cells, and an independent activation journal.
For a cross-zone qualification, place the three source voters in distinct availability zones and record their placement with the evidence.
Use a fresh source database and fresh keeper media for each case.
Provision the destination attachment and the broker's destination journal reader, object namespace, and attestation signer before the run.
Use an Object Lock allocation for destination custody, as required by hosted staging.
The source application binding needs named routes to the three voters so that the probe and recovery can reach a lone survivor.
Use a Multi-enabled `rtdb` binary with the `backup-object-holds` feature and install PyArrow for the Flight driver.
On macOS, run the drill from a shell with `ulimit -s 32768` when using a debug binary so hosted staging has enough stack space.

The read-only probe can also run independently.

```sh
rtdb multi-backup recovery-lag --journal source.json --incarnation "$SOURCE_INCARNATION" \
  --authority-journal activation.json --authority-id "$AUTHORITY_ID" --cell-id "$SOURCE_CELL" \
  --database "$DATABASE"
```

The probe returns the quorum-published head, each verified voter's certified position, and the position it could read from that keeper.
A missing certificate, unreadable tip, or unavailable head leaves the corresponding gap unknown.
A zero record gap means that the keeper's readable tip reached or passed the independently observed head.
Restoring a cut also requires its checkpoint objects, key generation, and complete replay suffix.
The drill combines these observations with the Flight receipts it actually saw, so its counts of uncovered writes exclude internal journal records.
The age in seconds is the age of the oldest acknowledgement beyond that keeper's readable cut at the start of each probe.

Pass an explicit plan and select `connected`, `lagging`, `reconnected`, or `below-floor`.

```sh
python3 rust/bench/gateway_recovery_drill.py \
  --plan staging-recovery.json --output evidence/reconnected --case reconnected
```

```json
{
  "disposable": true,
  "rtdb": "/opt/rtdb/bin/rtdb",
  "gateway": {
    "endpoint": "grpc+tls://flight.staging.example.net:443",
    "database": "recovery-drill",
    "user": "drill",
    "password_file": "/run/recovery/password",
    "ca_file": "/run/recovery/ca.pem"
  },
  "source": {
    "incarnation": "10000000-0000-0000-0000-000000000001",
    "revision": 1,
    "cell": "20000000-0000-0000-0000-000000000001",
    "journal": "/run/recovery/source.json",
    "key_vault": "/run/recovery/source-keys",
    "bucket": "recovery-drill-source",
    "region": "us-east-1"
  },
  "destination": {
    "cell": "20000000-0000-0000-0000-000000000002",
    "journal": "/run/recovery/destination.json",
    "key_vault": "/run/recovery/destination-keys",
    "bucket": "recovery-drill-destination",
    "region": "us-east-1"
  },
  "activation": {
    "id": "30000000-0000-0000-0000-000000000001",
    "journal": "/run/recovery/activation.json",
    "socket": "/run/recovery/authority.sock",
    "attestation_key": "/run/recovery/destination-attester.pkcs8"
  },
  "survivor": "40000000-0000-0000-0000-000000000001",
  "hooks": {
    "checkpoint": ["/opt/staging-drill/checkpoint"],
    "partition_survivor": ["/opt/staging-drill/partition-survivor"],
    "reconnect_survivor": ["/opt/staging-drill/reconnect-survivor"],
    "lose_quorum": ["/opt/staging-drill/lose-quorum"],
    "route_successor": ["/opt/staging-drill/route-successor"]
  }
}
```

The hooks are argument vectors for the staging deployment's infrastructure commands.
Each receives `RTDB_RECOVERY_DRILL_DATABASE`, `RTDB_RECOVERY_DRILL_SOURCE_INCARNATION`, and `RTDB_RECOVERY_DRILL_SURVIVOR`.
The checkpoint hook returns after the source checkpoint is published.
The partition hook interrupts replication from the source writer to the named survivor while leaving that keeper reachable from the probe.
The lagging case accumulates the configured number of uncovered acknowledgements before removing quorum.
The reconnected case restores replication and waits until the survivor can serve a certified cut covering the last acknowledgement observed before reconnection.
The below-floor case installs the pre-fault quorum head as a signed lineage floor while the surviving keeper is still partitioned.
It requires staging to refuse the stale cut with `rtdb/lineage-floor` and publication to refuse the missing installation with `rtdb/activation-installation-required`.
The driver verifies that the activation binding still points to the original incarnation with its grants closed.
The runner checks the verified voter set again before it invokes the loss hook.

The loss hook receives the exact two keeper UUIDs in `RTDB_RECOVERY_DRILL_LOST_KEEPERS` and returns only after those disposable voters can no longer serve.
It checks that the resources still belong to the same disposable source incarnation and writes JSON containing `incarnation` and `lost_keepers`.
The optional routing hook receives `RTDB_RECOVERY_DRILL_DESTINATION_INCARNATION` and `RTDB_RECOVERY_DRILL_DESTINATION_CELL` after activation publishes the successor.
Omit that hook when the gateway follows the activation publication itself.
The driver uses the same endpoint and database selector before and after loss.

The runner calls the actual begin, freeze, stage, acquire, attest, record, and publish commands for a successful recovery.
The destination profile measures checkpoint bootstrap and installation, then separates object-hold acquisition into inventory open, checkpoint inspection, plan persistence, hold application, and verified readback.
It reports `accept-unknown-tail` with an unknown source tail because the original quorum did not certify a sealed source end.
It records source acknowledgements, keeper observations, gateway failures, and the first successor receipt.
It verifies the expected presence and exact values of acknowledged rows through a gateway `rtdb.v1.Query` at or after the greatest acknowledged successor position.
It reports both fault-injection-to-receipt and confirmed-quorum-loss-to-receipt times.
The stage subprocess records JSON events under `xtdb.recovery`.
They include source discovery, grant drain, proof download and verification, checkpoint and attached object reads, and destination bootstrap and installation.
The report retains those phase timings and the command logs.
Some timings are nested, so summing them counts their work twice.
