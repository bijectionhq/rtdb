import Std

set_option autoImplicit false

/-!
# RTDB.Read.ReplicaPublication

A followed replica shows its readers only positions a served log kept a claim for.

The claim is what raises the one incident when a declared loss revokes a position somebody read, and a position a loss
already revoked is refused for ever. So the head readers see must not move without a kept claim, also on the turn that
finds the segment fenced, when the replica asks for no claim any more but may have folded further.

`shows` and `asks` are those of `rtdb_database::replica::publication`, linked by the area `replica_publication`. That a
turn installs the answer of `Claimed::keep` with the position it asked for, and shows nothing when it is refused, is
call-site reading of `Replica::publish`.
-/

namespace RTDB.Read.ReplicaPublication

/-- The folded head is shown without asking. -/
def shows (folded claimed : Nat) (stands follows : Bool) : Bool := decide (folded = claimed) && (stands || !follows)

def asks (folded claimed : Nat) (stands follows : Bool) : Bool := follows && !(shows folded claimed stands follows)

/-- One turn: what the follower folded, and the answer if a claim is asked for. -/
structure Turn where
  folded : Nat
  stands : Bool
  follows : Bool
  kept : Bool

structure Replica where
  /-- The position of the head readers see. -/
  shown : Nat
  /-- The position of the last claim kept. -/
  claimed : Nat
  /-- Every position a claim was kept for. -/
  kept : List Nat

/-- A replica is spawned once a claim on its first position is kept. -/
def spawned (position : Nat) : Replica := ⟨position, position, [position]⟩

def Replica.turn (r : Replica) (t : Turn) : Replica :=
  if shows t.folded r.claimed t.stands t.follows = true then ⟨t.folded, r.claimed, r.kept⟩
  else if (asks t.folded r.claimed t.stands t.follows && t.kept) = true then ⟨t.folded, t.folded, t.folded :: r.kept⟩
  else r

def Replica.run (r : Replica) (turns : List Turn) : Replica := turns.foldl Replica.turn r

structure Sound (r : Replica) : Prop where
  shown_claimed : r.shown = r.claimed
  claimed_kept : r.claimed ∈ r.kept

theorem turn_sound (r : Replica) (t : Turn) (sound : Sound r) : Sound (r.turn t) := by
  unfold Replica.turn
  split
  next shown =>
    have same : t.folded = r.claimed := of_decide_eq_true (Bool.and_eq_true_iff.mp shown).1
    exact { shown_claimed := same, claimed_kept := sound.claimed_kept }
  next =>
    split
    · exact { shown_claimed := rfl, claimed_kept := List.mem_cons_self }
    · exact sound

theorem run_sound (turns : List Turn) (r : Replica) (sound : Sound r) : Sound (r.run turns) := by
  induction turns generalizing r with
  | nil => exact sound
  | cons t rest ih => exact ih (r.turn t) (turn_sound r t sound)

theorem turn_kept (r : Replica) (t : Turn) (q : Nat) (member : q ∈ (r.turn t).kept) :
    q ∈ r.kept ∨ (t.kept = true ∧ t.folded = q) := by
  unfold Replica.turn at member
  split at member
  · exact Or.inl member
  · split at member
    next asked =>
      cases List.mem_cons.mp member with
      | inl same => exact Or.inr ⟨(Bool.and_eq_true_iff.mp asked).2, same.symm⟩
      | inr old => exact Or.inl old
    next => exact Or.inl member

theorem run_kept (turns : List Turn) (r : Replica) (q : Nat) (member : q ∈ (r.run turns).kept) :
    q ∈ r.kept ∨ ∃ t ∈ turns, t.kept = true ∧ t.folded = q := by
  induction turns generalizing r with
  | nil => exact Or.inl member
  | cons t rest ih =>
    cases ih (r.turn t) member with
    | inl here =>
      cases turn_kept r t q here with
      | inl old => exact Or.inl old
      | inr now => exact Or.inr ⟨t, List.mem_cons_self, now⟩
    | inr later =>
      cases later with
      | intro u found => exact Or.inr ⟨u, List.mem_cons_of_mem t found.1, found.2⟩

/-- After any number of turns readers see the position the replica was spawned at or one whose claim was kept. -/
theorem readers_see_only_kept_positions (position : Nat) (turns : List Turn) :
    ((spawned position).run turns).shown = position
      ∨ ∃ t ∈ turns, t.kept = true ∧ t.folded = ((spawned position).run turns).shown := by
  have sound := run_sound turns (spawned position) { shown_claimed := rfl, claimed_kept := List.mem_cons_self }
  have member : ((spawned position).run turns).shown ∈ ((spawned position).run turns).kept := by
    rw [sound.shown_claimed]
    exact sound.claimed_kept
  cases run_kept turns (spawned position) _ member with
  | inl first => exact Or.inl (List.mem_singleton.mp first)
  | inr later => exact Or.inr later

/-- A position every claim on which is refused, as one above a declared loss is, is never shown. -/
theorem a_refused_position_is_never_shown (position refused : Nat) (turns : List Turn) (other : position ≠ refused)
    (answers : ∀ t ∈ turns, t.folded = refused → t.kept = false) :
    ((spawned position).run turns).shown ≠ refused := by
  intro same
  cases readers_see_only_kept_positions position turns with
  | inl first => exact other (first.symm.trans same)
  | inr later =>
    cases later with
    | intro t found =>
      have kept := found.2.1
      rw [answers t found.1 (found.2.2.trans same)] at kept
      exact Bool.noConfusion kept

end RTDB.Read.ReplicaPublication
