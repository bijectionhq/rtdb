# Proposal for Logkeeper: retired CAs certify kept evidence and open no connection

**This was the proposal to Logkeeper. Logkeeper has built the two verifiers since, and RTDB pins them; [the call sites](logkeeper-verifier-split.md) follow. RTDB still refuses a retired CA.** Paths and names are those of Logkeeper at `742d74890da37c283ec8d0cf3f885bc9d23f462e`, the revision that RTDB pinned then. Logkeeper's review of the first version is worked in.

## The problem

- Each process has one CA bundle (`NodeIdentity::roots`). It decides who connects, and it judges every signature, whatever its age. A chain is checked at the time that the signature states.
- So an operator who takes an old CA out of the bundle also takes away the proof of everything that was signed under it. If the CA stays, its certificates still connect.
- In a keeper, `predecessor_holds` (`keeper/src/core/mod.rs`) refuses a genesis whose predecessor cites evidence of the lost CA, as `Forged`, at every member. The database takes no write until the CA is back.
- A keeper that starts reads its pool's directory from the last snapshot on (`proto/src/directory/view_chain.rs`). It verifies the snapshot and every delta since, and a snapshot comes every 64 changes, so they can be months old. Without the CA the directory cannot be read, and nobody can propose a change to it either.
- In the client, one verifier serves both ages. `Appended::verify` (`contract/src/api.rs`) judges the segment's writer binding, which is kept, and the votes of the reply, which are fresh, with the same `&dyn IdentityVerifier`.
  RTDB's own `EvidenceVerifier` (`rust/crates/deploy/src/providers/evidence.rs`) therefore certifies a fresh reply under a retired CA too, if the reply states an old time. The kind of the signature does not help: a vote, a fence of this round and a kept fence are all `SignKind::Position`.

RTDB cannot separate the two alone. So `deployment.cloud.retiredTrust` must be empty until the types below exist.

## The input

A new optional field of the keeper's config, beside `ca` in `server/src/config.rs`:

```json
"retired_ca": [{ "pem": "/etc/logkeeper/retired-ca-1.pem", "retired_at_ms": 1772366400000 }]
```

- `pem` is a file with the anchors of one former CA. `retired_at_ms` is the last millisecond, by the signature's stated time, at which a signature under it counts. It is required.
- The stated time is when a segment was opened (writer binding), when a fence was signed, or when a directory delta was signed. It is not when the certificate was issued.
- The operator sets the end of the last certificate that the old CA issued, the later one of both fleets. RTDB's issuer gives 24 hours to nodes and keepers. Logkeeper's own module gives keepers up to 7 days (`pki.validity_days`).
  No honest signature is later than that, because the chain is checked at the stated time. The five minutes for clocks that differ are a wait before the CA leaves the bundle, and no part of `retired_at_ms`.
- The keeper refuses to start if a retired CA has the same public key as an anchor of `ca`, or if `retired_at_ms` is in the future.
- It cannot see a retired CA that is subordinate to a root still in `ca`. Its certificates still connect, and the guide must say so.
- An empty or absent list behaves as today. `ReloadingIdentity` reads the files again together with `ca`. A reload that is refused keeps the set it had.

**The list does not protect against a leaked key.** No signature binds the stated time, so whoever holds the key writes any time up to `retired_at_ms`. What holds him back is that the evidence must stand in a register or a bucket, or come over a connection under a live certificate. The write access to the registers and buckets protects, not the list.

## Two types, one for kept and one for fresh

- `Anchors` (live) and `RetiredCa { roots, through_ms }` are different types. `NodeIdentity` holds only the first, so no TLS configuration can be built from the second.
- `IdentityVerifier` stays for fresh answers and callers, and a new trait in `contract` judges kept evidence. Neither implements the other. A verifier of kept evidence gives its live half for fresh answers, and there is no way back.
- "Counts under a retired CA" is one pure rule with a contract: the live anchors did not vouch, and `at_ms <= through_ms`.
- RTDB's `EvidenceVerifier` then implements the new trait alone.

## Where it counts, and where it never does

| Check | Anchors |
|---|---|
| Predecessor of a genesis (`predecessor_holds`: a `Sealed` checkpoint, a fork's parent, a declared loss) | `ca`, then each retired CA whose `retired_at_ms` is not before the stated time |
| Pool directory: the snapshot and the deltas since (`SignedView`) | the same |
| Client: basis of a head, carried checkpoint, walks, recorded ends, key retirement | the same |
| Client: writer binding of a segment that stands, and votes that were kept | the same |
| Writer binding of a new genesis | `ca` alone |
| Votes and fences of this round, time witnesses, drops | `ca` alone |
| Fence replies in a `Repair` | `ca` alone: each recovery fences again and sends the replies of that round |
| Entries in the hint register, the keeper's own included | `ca` alone, as today: a forged entry could make a healthy keeper set its data aside |
| Connections, and the check of open ones after a reload | `ca` alone |

A `Committed` checkpoint is signed by the segment's writer key and needs no CA.

## The tests

In `keeper/src/core/tests.rs`, with two CAs and a segment that was fenced and carries a `Sealed` checkpoint under the first:

1. `ca` has the second CA alone, and there is no retired CA: the next genesis is refused `Forged`.
2. The first CA is retired after the fence: the same genesis is `Created`.
3. The first CA is retired before the fence: `Forged`.
4. The writer binding of the new genesis is signed under the retired CA, at a time before the retirement: `WriterUnbound`.
5. A `Repair` with fence replies under the retired CA is refused.

Beside the tests of the view chain:

6. A keeper that starts reads a directory whose deltas were signed under a retired CA, and refuses it without that CA.

In the client:

7. A vote and a fence of this round under a retired CA, dated before the retirement, do not count. The same fence in a carried checkpoint does.

In `net/src/transport/identity_tests.rs` and `server`:

8. A certificate of the retired CA cannot open a connection, and an open connection closes at the reload that retires its CA.
9. The same key in both places, and a retirement in the future, each stop the start with a clear message.

## The order of the rollout

The config refuses unknown fields, so a keeper of an older build does not start with the new one.

1. Logkeeper releases the field and the two types. RTDB raises its pin and its keeper image, moves `EvidenceVerifier` to the new trait, takes back the refusal of `retiredTrust`, and lets the `keeper-fleet` module write the files and the field. All processes and keepers run that release with an empty list.
2. The bundle gets the new CA beside the old one, on every process and keeper, and then the new issuer comes in. Wait until the last old certificate of both fleets has ended, plus five minutes.
3. Start every stopped keeper once, so that its own hint entry is signed under the new CA.
4. In one change the old CA leaves the bundle and enters the list, on both sides, in any order.
5. No older image comes back while the list has an entry. To go back, put the old CA into the bundle, empty the list, and then change the image.

In both modules a keeper gets `ca.pem` with its instance (`user_data`), and a new instance has an empty store. So steps 2 and 4 each replace the whole fleet, one zone at a time. A file that can change in place should come first.

An entry stays as long as any evidence under it. For forks and declared losses that is as long as the database.

## Until then

Do not remove a CA from the bundle of a cell that has data. Adding one is safe.
It is not enough that every database has opened a segment under the new CA: carried `Sealed` checkpoints, forks, declared losses and pool directories can still rest on the old one.
If the key of a CA leaked, stop its issuer, close the network path and the bucket access, and keep the bundle.
