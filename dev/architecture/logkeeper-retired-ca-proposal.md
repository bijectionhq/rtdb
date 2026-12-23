# Proposal for Logkeeper: retired CAs certify old evidence and open no connection

**This is a proposal to Logkeeper. None of it is built there.** Paths and names are those of Logkeeper at `190d512500875f2470757733f82949d56a1e33c1`, the revision that RTDB pins.

## The problem

- A keeper checks the evidence of a segment's predecessor before it creates the segment: `Segments::genesis` in `keeper/src/core/genesis.rs` calls `predecessor_holds(&genesis, self.settings.identity.verifier())`.
- That verifier is `CaIdentityVerifier` over `NodeIdentity::roots`, the one CA bundle of the process. It also decides who connects.
- So an operator who takes an old CA out of the bundle also takes away the proof of everything that was signed under it. The next segment of a database whose last segment was signed under the old CA is refused `SegRefusal::Forged`, by every member. The database takes no write until the CA is back.
- If the CA stays in the bundle, its certificates still connect. After a leak of its key that is exactly what must stop.
- RTDB has separated the two on its side: `deployment.cloud.retiredTrust`, `EvidenceVerifier` in `rust/crates/deploy/src/providers/evidence.rs`. Without the same in the keeper, a cell cannot retire a CA while one database, parked ones included, still ends under it.

## The input

A new optional field of the keeper's config, beside `ca` in `server/src/config.rs`:

```json
"retired_ca": [{ "pem": "/etc/logkeeper/retired-ca-1.pem", "retired_at_ms": 1772366400000 }]
```

- `pem` is a file with the anchors of one former CA. `retired_at_ms` is the last millisecond, by the signature's stated time, at which a signature under it counts.
- `retired_at_ms` is required. Without it, the input would make a leaked key good again: whoever holds it could sign evidence dated today.
- The stated time is when the segment was opened, or when the checkpoint, the fence or the root was signed. It is not when the certificate was issued, and a process signs until its certificate ends.
  So the operator sets the end of the last certificate that the old CA issued plus five minutes for clocks, and makes the change only after that time.
- After a leak of the CA's key, the operator sets the time of the leak at the latest. That also refuses honest evidence signed after it: a database whose last segment was fenced or checkpointed under the old CA after that time cannot open its next segment.
  A later time lets it go on, and accepts whatever the holder of the key dated up to then.
- The bound has a limit that the documentation should state. The stated time is the signer's own, so the holder of a leaked key can still write an earlier one.
- The keeper refuses to start if a retired CA has the same public key as an anchor of `ca`, whatever its name, or if `retired_at_ms` is in the future. In both cases the input would not do what it says.
- An empty or absent list behaves as today.
- `ReloadingIdentity` reads these files again together with `ca`, and its fingerprint covers them. A reload that is refused keeps the set it had.

## Where it counts, and where it never does

| Check | Anchors |
|---|---|
| Predecessor of a genesis (`predecessor_holds`: checkpoint, fence, basis of a root) | `ca`, then each retired CA whose `retired_at_ms` is not before the stated time |
| Fence replies in a `Repair` (`Segments::repair`), for a segment that was fenced before the change | the same |
| Writer binding of the new genesis (`verify_writer_binding`) | `ca` alone |
| Connections: `acceptor_with`, `KeeperVerifier`, and the check of open connections after a reload | `ca` alone |
| The keeper's own entry in the hint register | `ca` alone, as today |

The smallest change keeps one more verifier beside the present one.
`Trust::Signed` in `keeper/src/identity/trust.rs` gets a third part `evidence`, and `KeeperIdentity::evidence_verifier()` returns it. The first two rows of the table use it, and all other callers keep `verifier()`.
The retired anchors must stay a separate type that `NodeIdentity` does not hold, so that no TLS configuration can read them by mistake.

A keeper that stood still across the change cannot verify its own old entry. The rule of today stays: start every stopped keeper once before the CA leaves `ca`.

## The tests

In `keeper/src/core/tests.rs`, beside `append_fence_repair_drop_and_checkpoint_predecessor`, with two CAs and a segment that was fenced and checkpointed under the first:

1. `ca` has the second CA alone, and there is no retired CA: the next genesis is refused `Forged`.
2. The first CA is retired after the fence: the same genesis is `Created`.
3. The first CA is retired before the fence: `Forged`.
4. The writer binding of the new genesis is signed under the retired CA, at a time before the retirement: `WriterUnbound`.

In `net/src/transport/identity_tests.rs`:

5. A certificate of the retired CA cannot open a connection, and an open connection closes at the reload that retires its CA.

In `server`:

6. A CA in both places, the same key under another name, and a retirement in the future each stop the start with a clear message.

## The order of the rollout

The config refuses unknown fields, so a keeper of an older build does not start with the new one.

1. Logkeeper releases the input. RTDB raises its pin and its keeper image, and all keepers run that image. Nothing else changes.
2. RTDB's `keeper-fleet` module writes the files and the field from `retired_ca_pem`, the variable that its own processes already read. An empty list writes no field.
3. The operator follows "Rotate the cell's CA" in `aws/terraform/rtdb-cell/README.adoc`, and waits until `retired_at` has passed. In one apply the old CA leaves `identity.ca_trust_pem` and enters `retired_ca_pem`.
   RTDB and the keepers may restart in any order. A keeper that still has the old bundle accepts the old evidence, and one with the new bundle accepts it as well.
4. RTDB removes the warning from that section.

A keeper image without the input must not come back while `retired_ca_pem` has an entry: it would refuse to start.
To go back, put the old CA into `identity.ca_trust_pem`, empty `retired_ca_pem`, apply, and then change the image.

## Until then

Keep the old CA among the trust anchors until every database has opened a segment under the new one.
If the key of the old CA has leaked, there is no way today to shut it out and to keep every database writable.
