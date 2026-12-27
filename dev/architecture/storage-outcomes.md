# Storage outcomes

What RTDB promises to a caller about one request, where the caller knows none of RTDB's error kinds.
RTDB says what happened to the request, and mechanically why.
Whether a person should wait, sign in, correct something or call an operator is the caller's to decide, and so are its texts and its retry schedule.
In Bijection that is `crates/outcome`.

## The four classes

`rtdb_value::error::OutcomeClass` is the class of a request:

| Class | What it says | What settles it |
| --- | --- | --- |
| `Done` | The request was answered. | Nothing is open. |
| `Refused(StorageRefusal)` | Nothing was applied, and the storage decided so. | Nothing is open. |
| `Unknown` | The request may have applied. | The retry key that the request was sent under: ask with it, or send the same request again. |
| `Failed(Transient)`, `Failed(Permanent)` | Nothing was applied, and the request is not the cause. | Nothing is open. |

`Transient` says that the cause can pass by itself, and `Permanent` that somebody has to repair or change the deployment.
Neither says when to ask again.

`Unknown` carries no key.
The caller chose the key and holds it already, so RTDB mints no second one.
A request without a key, such as a write through Flight SQL, has nothing that settles it, and its caller learns the outcome only by reading.

## The reasons of a refusal

| `StorageRefusal` | Meaning | Examples |
| --- | --- | --- |
| `GuardConflict` | The state that stands differs from the one that the request needs. | a failed assertion, a moved head, a fence, a taken name |
| `ScopeDenied` | The caller may not do this, or not here. | no matching rule, a row outside the scope |
| `KeyExhausted` | The retry key decides nothing any more. | bound to another request, bound to another birth, expired |
| `HistoryTrimmed` | The history that the request names is no longer kept, or a restore undid it. | a retired cut, an expired cursor |
| `BasisAhead` | The request names a position that the head has not reached. | a basis or a cut past the head |
| `QuotaExceeded` | A limit, a budget or a stock has no room. | a batch over its size, an overloaded lane, a full log |
| `InvalidRequest` | The request is malformed, or not served here. | a bad predicate, an unsupported feature |
| `NotFound` | What the request names is not here. | no such table or database |
| `Closed` | What the request names has ended, or takes no such request as it stands. | a suspended database, an ended generation |
| `Cancelled` | The call ended before the request was decided. | a cancellation or a deadline before the hand-off |

## How the class is derived

The class is derived and never stored.
It comes from two facts:

1. Is the effect open? `Anomaly::fate` answers for the end of a request in this process, and `Anomaly::fate_after_send` for the reply to a request that was sent. If it is open, or the key may have been used before, the class is `Unknown`.
2. If nothing was applied, why? `Anomaly::unapplied_class` maps every `Kind`, and the fact beside it where there is one.

Both maps, `Kind::unapplied_class` and `rtdb_adapter_api::status::storage::unapplied_class`, list every kind and every wire reason without a wildcard arm.
A new kind or reason therefore does not compile until somebody gives it a class.
The class never reads `Repeat`.

`unapplied_class` alone answers for a read, which has no effect.
For a write it names the cause beside an unknown outcome and settles nothing.

## On the wire

A client reads `status::storage::outcome_class` from a `rtdb.data.v1.Refusal`.
Only `EFFECT_NOT_APPLIED` gives a refusal or a failure.
Any other effect, an effect that this build does not know and a refusal without a reason give `Unknown`.

Every reason but two implies its class.
`Busy` and `InvalidRequest` each stand for many causes, so their producer states the reason in `class`.
Where `class` is unspecified, `Busy` is `Failed(Transient)` and `InvalidRequest` is `Refused(InvalidRequest)`.

`Conflict` stands for each refusal that says no more than what stands now, and it is always a `GuardConflict`.
It gives the mutation and the places in it, and then the unit, the owner, the version or the lineage that stands there, or that nothing does.
A stale grant root, a superseded fence lineage, a stage of another owner, a refused binding, a hold on units that no closed version carries and an ended staged publication are all told so.
The error kinds inside RTDB still differ, because the writer decides by them whether to order a request again.
`Fenced` tells every refusal under a fence, and its `denial` says where the value of the fence was not judged.
A fence that is not enrolled yet is the one denial that passes, as `Failed(Transient)`.

## Idempotency keys

A caller hands over two values: an opaque `IdempotencyKey` of 16 to 56 bytes that are not all zero, and an `Option<Timestamp>`, the horizon.
`RetryIdentity::keyed` joins them, and `RetryIdentity::parts` gives them back.
With a horizon the receipt answers until then.
Without one the key is decided at most once for good.
The same key under another horizon is another identity, so a repeat states both as the first send did.

No caller packs a horizon into the bytes of a key.
The wire carries the two apart, in `RetryKey` and in the session's `ClientKey`.
The ledger joins them in one word, and only `retry_identity.rs` and `retry_identity/ledger.rs` know its layout.

## What is still open

- `Remedy.repeat` and `Repeat` still state whether a repeat is safe, in `Kind` and on the wire. The verdict of a write in `status/verdict.rs` reads it, and the area `error_table` proves it. Removing it needs one change here, in the proofs and in Bijection.
- `adapter-services/src/cell/lifecycle.rs` builds a relayed `Busy` or `InvalidRequest` again from the reason alone, so a relayed one loses its `class` and reads as unspecified.
- `ffi/src/fault.rs` has its own map to the three failing statuses and does not read `OutcomeClass`.
- `CutUnsealable` is `NotFound` as a kind, but the reason for an absent thing can be `IncompleteHistory` on the wire, which is `Failed(Transient)`.
- A perpetual key on the wire may have up to 63 bytes, and `IdempotencyKey` takes 56, the most that also fits beside a horizon.
