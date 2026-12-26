import Std

/-!
A list of the forks of a database misses none.

The one who deletes a database keeps every living copy of it, and learns of the copies only from this list. A fork that is
under way while the list is read is the case that matters.

Two orders decide it. A fork writes its edge in the parent's lineage register and then reads whether the parent is suspended or
ended. The list reads whether the parent is suspended or ended and then reads the register. So one of them sees the other.

Production correspondence:
- `Fork.edge`: `Seats::arm_fork_edge`. `Fork.judged`: the `forkable_parent` of `Act::Judge` (Verus `bear_run`), the read of the
  parent's head in `Seats::fork_root` for a fork in one step, and the one in `Seats::loss_successor_root`. Each of them is a
  linearizable register read and refuses a parent that ended, except at a sealed cut that is still retained.
- `Listing.judged`: the parent's head as `LifecycleActs::read` observes it for `LifecycleRead::Forks`. `Listing.registered`:
  `rtdb_lineage::lineage::recorded_forks`, which reads the edges and the pending link before the index of the children.
- `stops t`: at `t` the parent's committed head is suspended at the epoch of the answer, or ended for good.
- That an edge goes only after its birth is linked to the parent or refused for good is `RTDB.System.Compose.Lifecycle`
  with `settle_birth`, so every fork whose edge was written before the register was read is on the list or is never born.

One birth is outside: the fork that a Restore keeps, which that same suspension admitted. A Drop ends that exception, because
`fork_root` then refuses it as any other.
-/

namespace RTDB.Cell.ForkList

/-- One attempt to fork the parent, by the instants of its two steps. -/
structure Fork where
  edge : Nat
  judged : Nat

/-- One reading of the list, by the instants of its two steps. -/
structure Listing where
  judged : Nat
  registered : Nat

/-- The attempt passed its judgment of the parent. -/
def Fork.admitted (fork : Fork) (stops : Nat → Prop) : Prop := ¬ stops fork.judged

/-- The register held the edge, or what became of it, when the list read it. -/
def Listing.names (list : Listing) (fork : Fork) : Prop := fork.edge < list.registered

/-- Every fork that is admitted while nothing lifted what the list saw is on the list. -/
theorem no_admitted_fork_is_missing (stops : Nat → Prop) (list : Listing) (fork : Fork)
    (listOrder : list.judged < list.registered) (forkOrder : fork.edge < fork.judged)
    (stands : ∀ t, list.judged ≤ t → stops t) (admitted : fork.admitted stops) :
    list.names fork := by
  have before : fork.judged < list.judged := Nat.lt_of_not_le (fun later => admitted (stands _ later))
  exact Nat.lt_trans forkOrder (Nat.lt_trans before listOrder)

/-- The same over several pages, each read under what the first one saw: a fork that any page misses is refused. -/
theorem a_fork_missing_from_a_later_page_is_refused (stops : Nat → Prop) (first later : Listing) (fork : Fork)
    (pages : first.judged ≤ later.judged) (listOrder : later.judged < later.registered) (forkOrder : fork.edge < fork.judged)
    (stands : ∀ t, first.judged ≤ t → stops t) (missing : ¬ later.names fork) :
    stops fork.judged := by
  have after : later.registered ≤ fork.edge := Nat.le_of_not_lt missing
  exact stands _ (Nat.le_trans pages (Nat.le_of_lt (Nat.lt_of_lt_of_le listOrder (Nat.le_trans after (Nat.le_of_lt forkOrder)))))

/-- Control: a fork that is judged before it writes its edge can be admitted and missing. `prepare_fork` did so. -/
theorem a_judgment_before_the_edge_is_not_enough :
    ∃ (stops : Nat → Prop) (list : Listing) (fork : Fork), list.judged < list.registered ∧ fork.judged < fork.edge
      ∧ (∀ t, list.judged ≤ t → stops t) ∧ fork.admitted stops ∧ ¬ list.names fork :=
  ⟨fun t => 1 ≤ t, ⟨1, 2⟩, ⟨3, 0⟩, by decide, by decide, fun _ later => later, by simp [Fork.admitted], by simp [Listing.names]⟩

/-- Control: a list that reads the register first misses a fork that was admitted between its two reads. -/
theorem a_list_that_reads_the_register_first_is_not_enough :
    ∃ (stops : Nat → Prop) (list : Listing) (fork : Fork), list.registered < list.judged ∧ fork.edge < fork.judged
      ∧ (∀ t, list.judged ≤ t → stops t) ∧ fork.admitted stops ∧ ¬ list.names fork :=
  ⟨fun t => 3 ≤ t, ⟨3, 0⟩, ⟨1, 2⟩, by decide, by decide, fun _ later => later, by simp [Fork.admitted], by simp [Listing.names]⟩

/-- The selected end agrees with the position read from a terminal head. -/
def selectedEnd (ended : Bool) (recorded selected : Nat) : Prop :=
  ended = true ∧ recorded = selected

def atInheritance (cap last source : Nat) : Prop := source = last ∧ last = cap

def probeRoot (cap last : Nat) : Option (Bool × Nat) → Option Nat
  | some (true, source) => if source = last ∧ last = cap then some cap else none
  | _ => none

def unregisteredCut (cut : Nat) (registered : Bool) : Option Nat :=
  if registered then none else some cut

theorem only_an_unwritten_child_can_skip_coverage (ended registered : Bool) (recorded selected cap source : Nat)
    (same : selectedEnd ended recorded selected) :
    (probeRoot cap selected (some (true, source))).bind (fun cut => unregisteredCut cut registered) = some recorded ↔
      atInheritance cap recorded source ∧ registered = false := by
  rw [← same.2]
  by_cases h : source = recorded ∧ recorded = cap
  · cases registered <;> simp [probeRoot, unregisteredCut, atInheritance, h.1, h.2]
  · simp [probeRoot, atInheritance, h]

theorem no_root_probe_for_a_loss_successor (cap last source : Nat) :
    probeRoot cap last (some (false, source)) = none := rfl

end RTDB.Cell.ForkList
