# How stored objects are read again to find damage

This is a proposal, and nothing in it is built.
It says who compares each stored object with its record, how often, what is written down, and what an operator sees.
How a damaged object is written back is in [the repair proposal](damaged-object-repair-proposal.md).

## The gap

RTDB rests on the premise X-8: a published object reads back unchanged.
Today an object is compared with its record when a read, a merge or an erase needs it, and once when it is shipped to the recovery region.
A file at the last level that no query asks for is compared by nobody for years, and neither is its recovery copy.

Damage to one of the two can be repaired from the other. Damage to both cannot.
If a copy is damaged at a rate of `r` a year and nobody looks, the chance that both are damaged after `T` years is about `(rT)²`, so the yearly loss grows with the age of the data.
If each side is read once in a period, only damage within the same period meets, and the yearly loss stays at about `r²(P₁ + P₂)/2`, with the two periods in years.
That is the whole benefit: the loss stops growing with age. It assumes that the two sides fail independently.

## What is read

Each database checks the objects in its own key space:

- every object that its newest root reaches in that space: catalog pages, data files, metadata files, series blocks, sections and the root object;
- every object there that its newest root has left and a relative still reads. A fork does not check what it inherits, so a family of 50 reads a shared file once.

The visitor that ships a recovery point already names each object of the first kind with what is recorded of it (`visit_catalog_objects`, `Reached`).
The second kind needs the search for a reader that collection makes (`Reachability::find_reader`), turned around: from a relative's pages to the objects of this space.
A parent that was dropped keeps such objects until its last relative ends, so its scrub runs until then too.

An object is judged as a shipment judges it (`hold_to_record`). Its record decides, and never the object's own header or the provider's tag.
Where a descriptor has no digest (`SealAlone`), only the seal is checked. The scrub counts these objects, so that the number is known.

The scrub asks the provider for the bytes (`ObjectRead::Fresh`). A cached page says nothing about the stored one.
A checksum that the provider computes does not replace the read, because X-8 is the provider's own promise.

Three things are not in it:

- **Whether a unit filter names each unit of its file.** The [storage page](storage.md) gave this task to a scrub. A wrong filter is a fault of the build that wrote it, and it is covered by a recorded digest like all other bytes, so it does not appear later. The writer of a file has to compare the filter with the rows before it publishes. A scrub would find the fault up to a period later, after an erase has passed the file over and given its receipt.
- **Log segments and key-home objects.** Keepers and the key home have their own checks and their own premises.
- **Certified images.** Each certificate has a full set of objects under its own prefix, and both regions read them back when it is made ([storage](storage.md)). So an image is as old as the last cut, and `RtdbRegionCoverageStale` tells when no newer one comes.

## When

A period has `N` slots of one day. An object belongs to the slot `sha256(key) mod N`, taken from the first eight bytes.
In slot `s` the scrub checks the objects whose number is `s mod N`.

The database keeps one record, `scrub/<db>`, with the last slot that ended.
A pass checks the slots after that one up to the present slot, but at most the last `N`, because an older one has the same objects as a newer one. Then it replaces the record with a compare-and-set.
So a node that was away skips nothing, a pass that stops is repeated from the last record, and two nodes that run the same slot only read twice.

What has to be proved, in Lean over the slots alone: an object that is reachable from slot `a` on is checked at least once by the time the record reaches `a + N`. It needs that the number of an object never changes, that a pass walks a root which was the newest after the pass began, and that `N` slots in a row meet each number once.

One slot costs one walk of the catalog and the bytes of `1/N` of the objects.
A cursor inside the catalog would save the walk. It would have to survive every merge that moves files between pages, and a slot number does not.

| Side | Period | Why |
|---|---|---|
| Serving region | 30 days | 1 TB is 0.4 MB/s, inside the region |
| Recovery copy | 90 days | 1 TB is 0.13 MB/s, and it crosses regions because no node runs in the recovery region |

Both are settings of the cell. With these the loss is `r²` times a sixth of a year.
Two periods of 30 days would halve that and triple the transfer between regions. Look up the provider's price for it before the default is final.

## Who does it

The node that runs the dues of the pool, with a new due `scrub/<db>`. It is armed at the birth of a database and arms itself again for the next slot.
A due reaches a parked database without a writer, and those are the ones that nobody reads.
Merge workers get no such job: a writer plans their work, and a parked database has none.

Two bounds hold for a node: one object of the scrub in memory at a time, and a rate in bytes per second for all databases together.
An object with a digest of its stored bytes is hashed as it arrives and never held whole.
If the rate does not suffice, the scrub falls behind and says so. It never takes from reads, writes or erases.

## What a difference means

A difference is first read again, once.
If the second read is whole, the damage was in transit. It is logged and nothing else follows.

An object that is gone, or was punctured, can be the right result of an erase or a collection that ran meanwhile.
So the scrub reads the root register again. It reports the object only if the newest root still reaches it, or for the second kind, if the relative still does.

What remains is damage. The scrub raises `rtdb_stored_object_damaged_total` as any reader does, with the kind `recovery copy of` for a copy, and puts the name into its record.
That list is read again in each slot, whatever its number, and a name leaves it when the object is whole or no longer reached.
It holds 64 names. If more objects are damaged, the record says so, and the next slots find them again.

## Repair in both directions

| Damaged | Whole | What happens |
|---|---|---|
| Object | Copy | The repair of the other proposal: the writer puts the copy's bytes in place, on the tag of the damaged object |
| Copy | Object | The same operation against the recovery bucket, with the bytes of the serving region. Today a person does this by hand |
| Both | None | Nothing is written. The incident says so. Only a version that the provider or a backup keeps can help, through `put-back` of the other proposal |

The second row needs what the first one has: the bytes pass the comparison, the put names the tag that was read, and a tombstone is never replaced.
Without that last rule, a repair could bring back what an erase took.

The other proposal asks whether a repair runs by itself. With a scrub it should.
The recorded digest admits one answer only, so there is nothing for a person to weigh, and each day of waiting is a day in which the second copy can fail. The incident is raised either way.
Its rule stays that a repair creates no missing object.
A name is repaired at most once in a slot, so a store that damages it again and again costs one put a day and stays on the list.

## What an operator sees

| Series | Meaning | Alert |
|---|---|---|
| `rtdb_stored_object_damaged_total` | exists. A new object was found damaged | `RtdbStoredObjectDamaged`, exists |
| `rtdb_stored_objects_damaged`, with the side as a label | names on the lists of the databases of this node | above 0 for a day: the repair did not work. It stays on until the object is whole, and the counter's alert does not |
| `rtdb_scrub_behind_seconds`, with the side as a label | age of the oldest slot that is over and not checked, over the databases of this node | above 3 days |
| `rtdb_scrub_unrecorded_objects` | objects that only their seal protects | none |

A scrub that does not run at all exports no age, so the alert on the second one also has to fire when the series is absent on a node of a serving pool.
In Bijection these become the rows of X-8 in its register of assumption alerts.
A copy that the provider keeps after its deletion stays unseen, because no read can show that.

## Order of the work

1. The writer compares a unit filter with the rows before it publishes a file.
2. The slot rule with its law, the record, the due, and the check of the serving region. From here on damage is found.
3. The check of the recovery copies.
4. The repair, in both directions, as one operation of the unit space.
5. The objects that only a relative reads, if step 2 did not include them.

Until step 4 a finding is an incident with a manual repair, as today, but it comes while the other copy is most likely whole.
