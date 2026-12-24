/-!
# How long a removed grant root can still admit

A cell's root set is one register whose version only grows. A node admits under the last set that it read, so a root that
was removed goes on admitting until the node reads again. Two rules limit that.

* **Data.** A write is decided only if its Permit stands at the version that the writer's node observes at the decision, or a
  later one (`rtdb_writer` `FiringAuthority::require_current`, over `rtdb_host` `standing` and `covers`). Once that node has
  seen the removal, no Permit given before it orders anything, however long the write waited
  (`a_seen_removal_stops_every_earlier_permit`). No clock is in that law.
* **Time.** Nothing tells a node of a removal that it has not read, and a read of rows orders nothing that could be fenced.
  So an observation serves for `window` after its read began (`rtdb_trust::trust_roots::ROOT_SET_REFRESH`, 30 s), counted
  through a host suspend (`rtdb_effects::HeldSince`), and nothing leaves under it later (`nothing_is_admitted_after_the_window`).

So a removed root admits no read and releases no answer `window` after its removal, and no write is decided under it later
than that (`no_write_is_decided_after_the_window`). `drift` is what a clock can lose against the register's time in one window:
at the 500 ppm that X-5 admits it is below 16 ms for 30 s.

What this does not say. The premise `read` is that a read of the register returns a version that stood at some instant after
the read began, which is the register's own linearizability. A terminal principal revocation is not here: it is ordered in the
log of the database and refuses at its position. The position of a Permit names the cell's root set, so a pool signer that was
replaced is refused by `window` alone. What a decided write needs to become durable is no part of the bound.
-/

namespace RTDB.Trust.RootStaleness

/-- What one node last read of the root set. -/
structure Observation where
  /-- When the read began, on the time of the register. -/
  began : Nat
  /-- The version that the read returned. -/
  seen : Nat

/-- The register's history: its version at each instant. -/
structure Register where
  version : Nat → Nat
  grows : ∀ {a b}, a ≤ b → version a ≤ version b

/-- A read returns a version that stood at an instant at or after its start. -/
def Observation.read (o : Observation) (r : Register) : Prop := ∃ at_, o.began ≤ at_ ∧ o.seen = r.version at_

/-- Rust `HeldSince::until`: the node uses its observation while less than `window` was counted since the read began, and its
clock loses at most `drift` in that time. -/
def Observation.Serves (o : Observation) (window drift now : Nat) : Prop :=
  ∃ counted, counted < window ∧ now ≤ o.began + counted + drift

/-- The writer's rule. `permit` is the version that the Permit was given under. -/
def Current (permit : Nat) (o : Observation) : Prop := o.seen ≤ permit

/-- `ROOT_SET_REFRESH`, in seconds. -/
def window : Nat := 30

/-- An observation whose read began at or after the removal shows it. `removed` is the first version without the root. -/
theorem a_later_read_shows_the_removal {r : Register} {o : Observation} {removal removed : Nat} (read : o.read r)
    (gone : removed ≤ r.version removal) (later : removal ≤ o.began) : removed ≤ o.seen := by
  obtain ⟨at_, after, eq⟩ := read
  have := r.grows (Nat.le_trans later after)
  omega

/-- **Time.** What an observation without the removal still admits or releases, it does within the window of the removal. -/
theorem nothing_is_admitted_after_the_window {r : Register} {o : Observation} {removal removed span drift now : Nat}
    (read : o.read r) (gone : removed ≤ r.version removal) (serves : o.Serves span drift now) (blind : o.seen < removed) :
    now < removal + span + drift := by
  obtain ⟨counted, inside, due⟩ := serves
  by_cases later : removal ≤ o.began
  · have := a_later_read_shows_the_removal read gone later
    omega
  · omega

/-- **Data.** Once the writer's node has seen the removal, only a Permit given after it orders a write. -/
theorem a_seen_removal_stops_every_earlier_permit {o : Observation} {permit removed : Nat} (current : Current permit o)
    (seen : removed ≤ o.seen) : removed ≤ permit :=
  Nat.le_trans seen current

/-- **A write.** One that is decided a window after the removal has a Permit from after the removal. When the Permit was
given, and how long the write then waited, are in no premise. -/
theorem no_write_is_decided_after_the_window {r : Register} {o : Observation} {removal removed span drift decided permit : Nat}
    (read : o.read r) (gone : removed ≤ r.version removal) (serves : o.Serves span drift decided) (current : Current permit o)
    (passed : removal + span + drift ≤ decided) : removed ≤ permit := by
  refine a_seen_removal_stops_every_earlier_permit current (Nat.le_of_not_lt fun blind => ?_)
  have := nothing_is_admitted_after_the_window read gone serves blind
  omega

/-- The number: a removed root admits, releases and orders nothing 30 s after its removal, and the drift of one clock. -/
theorem thirty_seconds {r : Register} {o : Observation} {removal removed drift now : Nat} (read : o.read r)
    (gone : removed ≤ r.version removal) (serves : o.Serves window drift now) (passed : removal + 30 + drift ≤ now) :
    removed ≤ o.seen := by
  refine Nat.le_of_not_lt fun blind => ?_
  have := nothing_is_admitted_after_the_window read gone serves blind
  simp only [window] at this
  omega

/-- The root set whose first version stands until second 1, when a root is removed. -/
def removedAtOne : Register where
  version now := if now < 1 then 1 else 2
  grows := by
    intro a b le
    show (if a < 1 then 1 else 2) ≤ (if b < 1 then 1 else 2)
    split <;> split <;> omega

/-- **Control.** Without the writer's rule a Permit that was given in time orders its write after any wait: the freshness of
the Permit's own observation says nothing of the instant of the decision. -/
theorem a_waiting_write_outlives_the_window (wait : Nat) :
    ∃ (o : Observation) (permit decided : Nat), o.read removedAtOne ∧ o.Serves window 0 decided ∧ 1 + window + wait ≤ decided ∧
      permit < 2 ∧ ¬ Current permit o := by
  refine ⟨⟨1 + window + wait, 2⟩, 1, 1 + window + wait, ⟨1 + window + wait, Nat.le_refl _, ?_⟩, ⟨0, by decide, by simp⟩,
    Nat.le_refl _, by decide, ?_⟩
  · show 2 = if 1 + window + wait < 1 then 1 else 2
    rw [ite_eq_right (by omega)]
  · show ¬ 2 ≤ 1
    decide

/-- **Control.** The window is needed: a node that has not read again admits under the removed root. -/
theorem an_unread_removal_admits :
    ∃ (o : Observation) (now : Nat), o.read removedAtOne ∧ o.Serves window 0 now ∧ 1 ≤ now ∧ o.seen < 2 :=
  ⟨⟨0, 1⟩, 29, ⟨0, Nat.le_refl _, rfl⟩, ⟨29, by decide, by decide⟩, by decide, by decide⟩

end RTDB.Trust.RootStaleness

#print axioms RTDB.Trust.RootStaleness.nothing_is_admitted_after_the_window
#print axioms RTDB.Trust.RootStaleness.a_seen_removal_stops_every_earlier_permit
#print axioms RTDB.Trust.RootStaleness.no_write_is_decided_after_the_window
#print axioms RTDB.Trust.RootStaleness.thirty_seconds
#print axioms RTDB.Trust.RootStaleness.a_waiting_write_outlives_the_window
#print axioms RTDB.Trust.RootStaleness.an_unread_removal_admits
