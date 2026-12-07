---
name: rtdb-object-boundaries
description: Where a piece of state or behaviour belongs in RTDB, and which object owns it. Read this when planning a change; when deciding which type holds some state, whether two fields are one value, whether something is one object or two, or where a method goes; when adding or moving a struct, enum, trait, or module; when adding a field that outlives a single call or spawning a task; when splitting a type up or merging two; when threading a value through a new parameter; on a side-map beside the objects it identifies, or a field only set in some states; and when reviewing a diff that does any of those.
---

# Object roles and boundaries

Interpret MUST, MUST NOT, SHOULD, SHOULD NOT, MAY per RFC 2119.

**You MUST identify an object's role before you change it, and what state it owns**, and **one object holds one role**: an object that owns a `tokio::select!` loop and also holds state others wait on is two objects that have not been separated yet.
A role is decided by the control flow an object owns, and confirmed by the state it holds.

**RTDB is a functional core with an imperative shell**, with autonomy substituted for purity: the shell decides what happens next, the core only does what it was asked.
Classify by autonomy, not by side effects — a byte-store `put` or log `append` does I/O and is still passive.

**Every object is an Active Object, a Passive Object or a Monitor Object** (POSA2, 2000).

## Active Object — it offers a choice among simultaneously-ready events

In Rust, it owns a `tokio::select!` (for example `HostDriver`, `AcceptanceRun`, `XtdbImport`, or a writer ordering loop).

**Test: does it decide *what happens next*, or only *how to do what it was asked*?**

- **A subordinate exposes a future or channel rather than spawning a loop of its own**, so the choice stays with the owner.
- **The choice makes it active, not `async`.**
  A long-running loop driven by one source with no choice stays passive.

## Passive object — everything it does completes on the caller's task

**Test: could it finish if nobody else ever ran?**

- **`.await` is allowed.**
  Store reads, log appends, codecs (`TransitCodec`, `XtdbPageReader`), and pure state folds complete on the caller's task.
- **Structured joins stay passive**: joining child futures before returning leaks no background task.
- **Spawning a detached task (`tokio::spawn`) that outlives the call is the tell** that an Active Object is hiding inside a passive surface.

## Monitor Object — passive state that callers wait on

State outliving a call, callers awaiting a condition over it, and a signal (`tokio::sync::watch`, `Notify`, or `Condvar`) that wakes them.
For example `HostLifecycle` or `HeadWatch<R>`.

**Test: does anyone wait on it?**

- **Single-writer discipline without a lock is still a Monitor if callers wait on it.**
- **A monitor's condition MUST be re-evaluable: a waiter arriving later MUST be able to reach a different verdict.**
  A latching failure state that permanently rejects later waiters is a monitor defect.

## One value — fixed identity, immutable state, one swap

An **identity** is a stable handle, its **state** is an immutable enum or struct held at one moment, and transitions swap the whole value atomically so no reader observes a torn mixture of two states.

**Test: name a value the identity holds in between.**
Two fields are one value exactly when you cannot.

- **Use a sealed `enum` carrying each state's exact data**, driven by an exhaustive `match` with no wildcard fallback.
- **Keep the value small**: inside goes what must be consistent together and nothing else.

## Accumulating state is a transient, not an atom

A **transient** is owned mutably (`&mut self`) by one writer and MUST NOT be observed mid-flight.
Once built, hand it over complete as an immutable value.

## Region and owner

- **A region groups by lifetime; a value groups by atomicity.**
- **A reference MUST NOT outlive its owner.**
  Drop handles and cancel child tokens before tearing down the resources they borrow.
