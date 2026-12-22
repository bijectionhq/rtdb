import RTDB.Log.Logkeeper

set_option autoImplicit false
set_option warningAsError true

/-!
# A commit shown by signatures is in the journal

`shown` (rust/crates/history/src/writer_evidence/commit.rs) reads the commit fields that certified writers signed. It
answers true for a position when a seal of the segment `S`, linked from the batch that holds the position, states a
commit at or above it, or when the writer of the segment that continues `S` from past the position states a commit of its
own first record, or when a quorum's votes hold the batch. `Claims.shown` is that answer as the function's Verus contract
gives it.

`Faithful` is the whole trusted statement: a certified writer signs no commit above what it observed, a segment that is
installed under a genesis naming the end of `S` was installed over that sealed end, and the votes come from a quorum of `S`
that admitted appends through the end they show. Logkeeper's `HeldVotes::check` answers the last from keeper signatures. A
proof that carries votes needs no word of a writer (`votes_need_no_writer`). In the other two cases a certified writer that
signs a false commit is outside this law.

The law places the position in the journal. That the record there is the one the seal signs is the frame evidence's
(`RTDB.Log.FrameCommitment`).
-/

namespace RTDB.Log.CommitEvidence

open _root_.Logkeeper _root_.Logkeeper.Ideal RTDB.Log.Logkeeper

/-- The signed commit fields a proof carries: the batch's own seal and the linked ones, then the successor segment, the
base of its genesis and the commit its writer signed, then the end a quorum's votes hold. -/
structure Claims where
  commits : List Nat
  next : Option (Nat × Nat × Nat)
  held : Option Nat

/-- What the production decision answers for a proof it admits. -/
def Claims.shown (claims : Claims) (position : Nat) : Prop :=
  (∃ c, c ∈ claims.commits ∧ position ≤ c) ∨
    (∃ T base commit, claims.next = some (T, base, commit) ∧ position < base ∧ base ≤ commit) ∨
    ∃ last, claims.held = some last ∧ position ≤ last

variable {W R D X : Type} {H : ChainHash D R} {d0 : D} {a : Sys Nat W R X}

/-- What certified writers owe the statements they sign, and what a round of votes that verifies shows. -/
structure Faithful (a : Sys Nat W R X) (S : Nat) (claims : Claims) : Prop where
  own : ∀ c, c ∈ claims.commits → c ≤ a.wcommit S
  next : ∀ T base commit, claims.next = some (T, base, commit) →
    commit ≤ a.wcommit T ∧ ((∃ t, a.installed T = some t) → ∃ sr, a.sealed S = some sr ∧ base = sr.E + 1)
  votes : ∀ last, claims.held = some last → (∃ t, a.installed S = some t) ∧ Committed a S last

private theorem observed (inv : Inv a) {S p : Nat} (positive : 0 < p) (claim : p ≤ a.wcommit S) :
    (∃ t, a.installed S = some t) ∧ Committed a S p := by
  rcases inv.wcommit_src S with none | ⟨f, member, segment, position⟩
  · omega
  · subst segment
    obtain ⟨_, t, _, installed, _⟩ := inv.facts_ok f member
    obtain ⟨g, gen, votes, quorum, accepted⟩ := inv.fact_committed member
    exact ⟨⟨t, installed⟩, g, gen, votes, quorum, fun k present vote =>
      Nat.le_trans claim (Nat.le_trans (Nat.le_of_eq position.symm) (accepted k present vote))⟩

/-- A position that signatures show committed is in the journal, unless its segment ended in a declared loss below it. -/
theorem shown_in_journal (inj : ChainInjective H) (reach : Reachable H d0 a) {S p : Nat} {claims : Claims}
    (faithful : Faithful a S claims) (positive : 0 < p) (shown : claims.shown p) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p := by
  have inv := reachable_inv inj reach
  rcases shown with ⟨c, member, reaches⟩ | ⟨T, base, commit, next, past, reaches⟩ | ⟨last, held, reaches⟩
  · obtain ⟨⟨t, installed⟩, committed⟩ := observed inv positive (Nat.le_trans reaches (faithful.own c member))
    exact journal_committed inj reach installed committed
  · obtain ⟨claimed, names⟩ := faithful.next T base commit next
    have ready : 0 < base := Nat.lt_of_le_of_lt (Nat.zero_le p) past
    obtain ⟨sr, sealedAt, ends⟩ := names (observed inv ready (Nat.le_trans reaches claimed)).1
    have within : p ≤ sr.E := by omega
    exact .inl ((journal_head_iff inv p).mpr (.inl (Nat.le_trans within (inv.history_agree sealedAt).2)))
  · obtain ⟨⟨t, installed⟩, g, gen, votes, quorum, accepted⟩ := faithful.votes last held
    exact journal_committed inj reach installed
      ⟨g, gen, votes, quorum, fun k present vote => Nat.le_trans reaches (accepted k present vote)⟩

/-- Votes alone place a position in the journal: nothing is asked of any writer's signed commit. -/
theorem votes_need_no_writer (inj : ChainInjective H) (reach : Reachable H d0 a) {S p t last : Nat}
    (installed : a.installed S = some t) (votes : Committed a S last) (positive : 0 < p) (within : p ≤ last) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p :=
  shown_in_journal inj reach (claims := ⟨[], none, some last⟩)
    { own := fun _ member => by simp at member
      next := fun _ _ _ next => by simp at next
      votes := fun other held => by
        have same : last = other := by simpa using held
        exact same ▸ ⟨⟨t, installed⟩, votes⟩ }
    positive (.inr (.inr ⟨last, rfl, within⟩))

/-- What the production `attests` answers for a frame whose decision commitment no longer opens: nothing when the header
commits to no decision, else whether signatures show the frame committed. -/
def attests {C : Type} (signed : Option C) (shown : Bool) : Option Bool :=
  signed.map fun _ => shown

/-- An erased answer is the same for every decision that could stand at its position, so it settles neither whose the
decision was nor what it decided. That it was the caller's key's is RTDB's word. -/
theorem attests_hides_the_decision {C : Type} (one other : C) (shown : Bool) :
    attests (some one) shown = attests (some other) shown := rfl

/-- Control: a frame that commits to no decision attests none, however well its commit is shown. -/
theorem undecided_attests_nothing {C : Type} (shown : Bool) : attests (none : Option C) shown = none := rfl

/-- Control: a batch whose only signed commit lies below it is not shown, however faithful its writer is. -/
theorem signed_only_shows_nothing {p c : Nat} (below : c < p) : ¬ (Claims.mk [c] none none).shown p := by
  intro shown
  rcases shown with ⟨other, member, reaches⟩ | ⟨_, _, _, next, _⟩ | ⟨_, held, _⟩
  · have same : other = c := by simpa using member
    omega
  · simp at next
  · simp at held

/-- Control: a successor that states no commit of its own first record shows nothing of its predecessor. -/
theorem idle_successor_shows_nothing {T p base commit : Nat} (idle : commit < base) :
    ¬ (Claims.mk [] (some (T, base, commit)) none).shown p := by
  intro shown
  rcases shown with ⟨_, member, _⟩ | ⟨_, _, _, next, _, reaches⟩ | ⟨_, held, _⟩
  · simp at member
  · simp only [Option.some.injEq, Prod.mk.injEq] at next
    omega
  · simp at held

/-- Control: votes for an end below the position show nothing of it. -/
theorem lower_votes_show_nothing {p last : Nat} (below : last < p) : ¬ (Claims.mk [] none (some last)).shown p := by
  intro shown
  rcases shown with ⟨_, member, _⟩ | ⟨_, _, _, next, _⟩ | ⟨other, held, reaches⟩
  · simp at member
  · simp at next
  · have same : last = other := by simpa using held
    omega

end RTDB.Log.CommitEvidence
