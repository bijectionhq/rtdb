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

/-- A fork child that wrote nothing. Its log starts empty at position zero, whatever cut of the parent it was born from. -/
def atInheritance (forked : Bool) (last : Nat) : Prop := forked = true ∧ last = 0

/-- `disposal::unwritten_fork`: the end of a child skips its coverage only when the child wrote nothing and registered no root
of its own. -/
def skipsCoverage (forked registered : Bool) (last : Nat) : Prop := atInheritance forked last ∧ registered = false

theorem only_an_unwritten_child_can_skip_coverage (ended forked registered : Bool) (recorded selected : Nat)
    (same : selectedEnd ended recorded selected) :
    skipsCoverage forked registered selected ↔ forked = true ∧ recorded = 0 ∧ registered = false := by
  rw [← same.2]
  exact and_assoc

theorem a_loss_successor_never_skips_coverage (registered : Bool) (last : Nat) :
    ¬ skipsCoverage false registered last := fun skips => Bool.noConfusion skips.1.1

/-- Control: the cut in the parent's log is no position of the child, so an end there does not tell an unwritten child. -/
theorem an_end_at_the_cut_of_the_parent_is_not_unwritten (registered : Bool) (cut : Nat) (positive : 0 < cut) :
    ¬ skipsCoverage true registered cut := fun skips => Nat.ne_of_gt positive skips.1.2

/-- A relative may rely only on the statement selected by the end for this database and covering its family. -/
def clearsFamily (selected sameDatabase covers : Bool) : Prop :=
  selected = true ∧ sameDatabase = true ∧ covers = true

theorem a_target_only_order_cannot_clear_a_relative (selected sameDatabase : Bool) :
    ¬ clearsFamily selected sameDatabase false := by
  simp [clearsFamily]

theorem clearance_requires_the_selected_database (selected sameDatabase covers : Bool)
    (cleared : clearsFamily selected sameDatabase covers) : selected = true ∧ sameDatabase = true :=
  ⟨cleared.1, cleared.2.1⟩

def terminalEvidence (decided split : Bool) : Prop :=
  decided = true ∨ split = true

def foreignReservation (ended reserved_elsewhere : Bool) : Prop :=
  ended = false ∧ reserved_elsewhere = true

def keepBinding (same_pool names_database : Bool) : Prop :=
  same_pool = false ∧ names_database = true

def clearMarker (same_database disposal_timer survives : Bool) : Prop :=
  same_database = true ∧ disposal_timer = false ∧ survives = false

def openHeldTail (retired admitted : Bool) : Prop :=
  retired = false ∧ admitted = false

def checkInheritance (dropped dropped_head : Bool) : Prop :=
  dropped = true ∧ dropped_head = true

def armRegisters (collected unborn named discarding : Bool) : Prop :=
  collected = true ∧ unborn = true ∧ named = true ∧ discarding = false

def keepBirth (discarding discarded : Bool) : Prop :=
  discarding = true ∨ discarded = true

def disposeHead (ours ended same_position : Bool) : Prop :=
  ours = true ∧ ended = true ∧ same_position = true

def inspectIncident (ended rooted : Bool) : Prop :=
  ended = true ∧ rooted = false

theorem a_selected_drop_needs_matching_evidence (selected same_database covered ours ended : Bool)
    (recorded chosen : Nat) (order : clearsFamily selected same_database covered)
    (head : disposeHead ours ended (recorded == chosen)) :
    selectedEnd ended recorded chosen ∧ ours = true ∧ selected = true ∧ same_database = true ∧ covered = true :=
  ⟨⟨head.2.1, eq_of_beq head.2.2⟩, head.1, order⟩

theorem a_split_keeps_its_evidence (decided : Bool) : terminalEvidence decided true :=
  Or.inr rfl

theorem a_live_foreign_binding_survives : keepBinding false true ∧ ¬ keepBinding true true :=
  ⟨⟨rfl, rfl⟩, fun h => Bool.noConfusion h.1⟩

theorem discard_excludes_register_cleanup (collected unborn named discarding discarded : Bool)
    (held : keepBirth discarding discarded) :
    ¬ armRegisters collected unborn named (discarding || discarded) := by
  intro armed
  exact Bool.noConfusion ((Bool.or_eq_true_iff.mpr held).symm.trans armed.2.2.2)

theorem a_foreign_birth_keeps_its_timer (ended elsewhere survives : Bool)
    (foreign : foreignReservation ended elsewhere) :
    ended = false ∧ elsewhere = true ∧ ¬ clearMarker true true survives :=
  ⟨foreign.1, foreign.2, fun clear => Bool.noConfusion clear.2.1⟩

theorem checks_before_skipping_coverage (retired admitted dropped dropped_head ended rooted : Bool)
    (tail : openHeldTail retired admitted) (child : checkInheritance dropped dropped_head)
    (incident : inspectIncident ended rooted) :
    retired = false ∧ admitted = false ∧ dropped = true ∧ dropped_head = true ∧ ended = true ∧ rooted = false :=
  ⟨tail.1, tail.2, child.1, child.2, incident⟩

end RTDB.Cell.ForkList
