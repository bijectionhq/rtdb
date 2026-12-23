# What a cell does while Control is away

Two parts of this page are built, and the owner can still veto them. The rest is not built.
Nothing was compiled, run or measured: the page comes from reading the source.

| | State | What it gives |
|---|---|---|
| A. A node starts from a copy of its pool's registered clock policy | **built** | a pool whose nodes all restart comes back without Control |
| B, option 2. The database's own log answers a commit that landed already | **built** | a client learns how its commit ended, without Control |
| B, option 1. More Control replicas | a setting of the operator, no code | everything goes on while one replica is left |
| B, option 3. Keys that belong to a database id | not built | new keyed commits during an outage, for clients that are changed |
| B, options 4 and 5 | not recommended | |

A new key is never accepted without Control.

What stands still today is listed in [control plane](control-plane.md), "What stands still while Control or a pool is away".

## Part A: the start of a node

### Why the start asks

A node reads its clock policy from its own configuration: how far the clocks that it trusts may be apart.
Control deletes the expired receipts of lifecycle orders, and it must wait long enough for the widest policy in use.
So a node tells Control its policy before it serves (`RegisterReceiptPolicy`), and Control joins it to what it holds for the pool.
The answer is only "done". The node learns nothing from it.
A join only gets wider, and nothing removes it.

By reading, this is the only step of the start that waits for Control.
Now it asks only when the copy does not cover its policy.

### The copy

| Question | Answer |
|---|---|
| Which record | One for each pool, `pool-clock-statement`: the registered bounds. It does not name the incarnation of the cell's authority, because no node may read that and so none could compare it |
| Who writes it | Control alone, after the registration has landed, whenever a node registers and the copy does not cover the pool's bounds yet |
| Who may read it | Every node, follower and edge of the cell. It lies among the cell's administrative records (`CellAdmin`), which they read today and only Control writes. **No grant is added.** The records that only Control may read stay closed |
| What a node learns that it may not learn today | The clock bounds that were registered for a pool, also for the other pools of its cell. It is a setting and holds no tenant data |
| When a node starts without asking | When the bounds in the record cover its own |
| How it judges that the record is fresh | It does not have to. See below |
| Old record | Safe. It states less than Control holds, so the node asks when it need not |
| Missing record, or one that does not decode | The node asks Control, as today |
| Forged record | A node cannot write there. Who can is Control or an administrator of the bucket, and both can delete the receipts anyway |

### The danger: an old policy after a tighter one

"Tighter" here means wider bounds, because Control then waits longer.

- **The node has the new, wider policy and the record is old.** The record does not cover the node, so the node asks Control. Without Control it does not start.
- **The node has the old, narrower policy and the pool has registered a wider one.** Control already waits longer than this node needs. The node starts, and that is what happens today as well: Control accepts a narrower policy and keeps the wider one.
- **The policy is made narrower on purpose.** The registered bounds do not shrink, so there is nothing to miss.

The statement "Control waits at least this long for this pool" stays true once it is true. That is why its age does not matter.
The code that registers shows it: `acquire_pool_policy` joins what the node asks with what the pool and the cell hold, the row of the pool only takes a join, and nothing deletes the row or its bounds.
So the order does not matter either: the copy is written after the registration, it only says what was registered, and a copy that fails or comes late is narrower than what Control holds.
A test registers a narrower policy after a wider one and finds the wide one in both places.
It would stop being true only if the registers of Control were emptied and the statement stayed.
Both lie in one bucket. No production code opens a second authority incarnation today; one that ever does must remove the statements first.

### What it does not solve

A pool gets its copy when one of its nodes starts with this release while Control is up. Until then its nodes ask as before.
A pool that never registered, and a pool whose policy becomes wider, still need Control for the first start.
A change of the clock policy should therefore not be rolled out while Control is away.

### The alternative: a copy on the node's own disk

It does not work here. Nodes run as tasks whose disk begins empty at each start, so a node that restarts has no copy.
With lasting disks a copy would be as safe as the record, for the same reason, but every new node would still need Control.

To take it back: remove the read before the start asks. The copies do no harm.

## Part B: commits under a client's own key

### What happens today

A client gives a key so that a repeated commit is not applied twice.
Before the write, the node asks Control to bind the key: this actor, this key, this database. Only then does the writer get the commit.
Without Control a new commit is refused with `prior use unknown`. Nothing is written, and the client repeats it later.
A commit that landed already is answered from the log of the database (option 2).
A commit without a key goes on. So the clients that take care are the ones that stop.

A client that drops its key to get through loses that care: if the answer is lost, it cannot find out how the commit ended.

### Why the answer needs Control

A request names a database by its **name**, and a name can pass to another database: after a drop and a new create, after a declared loss, or after a swap.

1. The client commits under key K to `orders`. The commit lands, and the answer is lost.
2. `orders` is dropped and created again.
3. The client repeats K. The new `orders` has never seen K, so its own log says "unused", and the commit would be applied a second time.

Control's binding stops step 3: it says that K belongs to the first database.
A key also belongs to the actor in the whole cell, so K at a second database is answered with the first one.

### What the database's own log can decide

| The log of the database that has the name now | What it proves |
|---|---|
| It holds the receipt of K | K was used here, and this is its outcome. Nobody else has to be asked, because K was bound to this database before it was written |
| It does not hold K | K was not committed **here**. It may be bound to an earlier database of the name, or to another name |

So the answer to "can prior use be decided from the database's own log for keys first used there" is: yes for a use, never for the absence of one.
Without Control exactly two things are unknown: whether K was bound at another database, and whether the actor was revoked for good a moment ago. Control checks that as well when it binds.

### What option 2 does

It is used only when no Control replica answered. A refusal by Control is an answer, and it stands.
The receipt goes to the same caller, for the same request under the same key and anchor, and a write needs the same rights as the first time.
The question how a commit ended names no request, so it is answered by the key alone, as with Control.
These are refused as before, with `prior use unknown`:

- a key without a receipt in this log. It can be bound elsewhere.
- another request under the key.
- a receipt that the database inherited from its parent or from a lost database. Only Control may point to those.
- a log that cannot be read, and a key past its horizon.

It decides no transaction and binds no key.
As every status does, it first finishes the mark of an erase that the receipt names, if a writer stopped in between.

To take it back: let the silence of Control be the refusal again (`KeyOrigin::Unanswered`).

### The options

| | Option | What works without Control | Cost | What it can get wrong |
|---|---|---|---|---|
| 1 | More Control replicas, one in each zone (`control_tasks.count`). The default is 2 | everything, while one replica is left | money, no code | nothing new. It does not help when Control fails as a whole, for example by a bad release |
| 2, built | Ask the database's own log when Control does not answer, and give a receipt that is there | the repeat of a commit that landed, and the question how it ended | small, no stored form | it cannot apply a key twice, because it decides nothing. An actor revoked a moment ago can still read its own receipt, for as long as the node's own view of revocations allows |
| 3 | The request names the database by its **id**, and the key then belongs to the actor and that id | every commit of such clients | medium: protocol, clients, and a separate space for these keys | a client that takes a new id for a repeat defeats it. The client must keep the id with the key. If one key could be used by name and by id, it could apply twice, so the two spaces must never meet |
| 4 | Accept a new key without Control when its horizon proves that it is younger than the name | most new commits | large: the time since when the database has the name, a mark in the head for keys that are not bound, and a rule for the next database of the name | see below |
| 5 | Nodes read and write the bindings themselves | everything | medium, and **a new grant** | one bad node could bind or block the keys of every actor in the cell, and the check of revocations moves from Control to each node |

**Why option 4 is not recommended.** A key can be bound at most one hour and one minute before its horizon.
If the horizon is later than that after the name was given to this database, no earlier database of the name can hold the key. That part is sound. Two gaps remain:

- **Another name.** The same actor may have used K at another database a minute ago. Then K applies at both.
- **After the outage.** K was accepted here and never bound. If the name passes on before K expires, the repeat finds no binding and applies again. So the head must say "keys up to this time are not bound", the next database of the name must take over that mark, and it must refuse those keys for about an hour. It has to hold as well when only this node lost Control and another node did not.

Each missed case is a key that applies twice, and no test of one database shows it.

### What is left

1. **Option 1** is a matter of the operator: three replicas, one in each zone, where clients use keys. The default stays 2.
2. **Option 3** only if a client must write new keys through an outage of Control. By-name keys stay as they are.
3. Options 4 and 5 not.

## What the owner decides

| | Question | State |
|---|---|---|
| 1 | May every node read the clock bounds that were registered for the pools of its cell? | built as yes, open to a veto |
| 2 | A receipt from the database's own log while Control is away? | built as yes, open to a veto |
| 3 | Keys that belong to a database id, in the protocol and the clients? | not built; only if somebody must write through an outage |
