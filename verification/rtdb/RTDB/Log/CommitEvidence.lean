import RTDB.Log.Logkeeper

set_option autoImplicit false
set_option warningAsError true

/-!
# A commit shown by signatures is in the journal

`shown` (rust/crates/frame-evidence/src/writer_evidence/commit.rs) reads the commit fields that certified writers signed. It
answers true for a position when a seal of the segment `S`, linked from the batch that holds the position, states a
commit at or above it, or when the writer of the segment that continues `S` from past the position states a commit of its
own first record, or when a quorum's votes hold the batch. `Claims.shown` is that answer as the function's Verus contract
gives it.

`Faithful` is what the law asks of the signatures: a commit that the writer of `S` signed lies in the sealed log of `S` or a
quorum admitted it, a segment whose writer signed a commit of its own continues `S` from its sealed end, and the votes come
from a quorum of `S` that admitted appends through the end they show. `RTDB.Log.SignedCommits.faithful` derives all three
from Logkeeper's contracts, given that a certified writer runs Logkeeper's code. A proof that carries votes needs nothing of
a writer (`votes_need_no_writer`).

The law places the position in the journal. That the record there is the one the seal signs is the frame evidence's
(`RTDB.Log.FrameCommitment`).
-/

namespace RTDB.Log.CommitEvidence

open _root_.Logkeeper _root_.Logkeeper.Ideal RTDB.Log.Logkeeper

/-- The optional path's kind and byte count, before the verifier reads any signatures. -/
def admitsEnvelope (envelope : Option (Nat × Nat)) (pathKind : Nat) : Prop :=
  match envelope with
  | none => True
  | some (kind, size) => kind = pathKind ∧ 0 < size

/-- The verifier and the caller each name a database, version and signed header digest. -/
def matchesFrame {D H : Type} (actual expected : D × Nat × H) : Prop :=
  actual = expected

/-- Which evidence the caller asks for on this attempt, including a replay. -/
def replyRequirement {R : Type} (requested : Bool) (quorum standard : R) : R :=
  if requested then quorum else standard

/-- The path handed to the keeper vote checker, before it validates the seals and signatures. -/
def votePath {P : Type} (sameSegment sameBatch : Bool) (direct linked : P) : Option P :=
  match sameSegment, sameBatch with
  | false, _ => none
  | true, true => some direct
  | true, false => some linked

/-- In the frame's segment, a distinct voted seal must be checked as the sole link. -/
theorem vote_path_exact {S : Type} (sameSegment sameBatch : Bool) (voted : S) (path : List S) :
    votePath sameSegment sameBatch [] [voted] = some path ↔
      sameSegment = true ∧ path = (if sameBatch then [] else [voted]) := by
  cases sameSegment <;> cases sameBatch <;> simp [votePath, eq_comm]

/-- A request for quorum evidence cannot be answered under the standard policy. -/
theorem quorum_required_iff {R : Type} (requested : Bool) {quorum standard : R}
    (distinct : standard ≠ quorum) :
    replyRequirement requested quorum standard = quorum ↔ requested = true := by
  cases requested <;> simp [replyRequirement, distinct]

/-- A supplied path must carry bytes of the requested kind even when the frame alone shows commitment. -/
theorem supplied_path_required {kind size pathKind : Nat}
    (admitted : admitsEnvelope (some (kind, size)) pathKind) :
    kind = pathKind ∧ size ≠ 0 :=
  ⟨admitted.1, Nat.ne_of_gt admitted.2⟩

/-- At a shared cut, one verification cannot answer for two different header digests. -/
theorem unique_header_at_cut {D H : Type} {actual : D × Nat × H} {db : D} {v : Nat} {one other : H}
    (first : matchesFrame actual (db, v, one)) (second : matchesFrame actual (db, v, other)) :
    one = other := by
  unfold matchesFrame at first second
  exact congrArg (fun frame : D × Nat × H => frame.2.2) (first.symm.trans second)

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

/-- What the signatures say of the log. `RTDB.Log.SignedCommits.faithful` derives it from Logkeeper's contracts. -/
structure Faithful (a : Sys Nat W R X) (S : Nat) (claims : Claims) : Prop where
  own : ∀ c, c ∈ claims.commits → (∀ g, a.gen S = some g → g.base ≤ c) →
    (∃ sr, a.sealed S = some sr ∧ c ≤ sr.E) ∨ ((∃ t, a.installed S = some t) ∧ Committed a S c)
  next : ∀ T base commit, claims.next = some (T, base, commit) → base ≤ commit →
    ∃ sr, a.sealed S = some sr ∧ base = sr.E + 1
  votes : ∀ last, claims.held = some last → (∃ t, a.installed S = some t) ∧ Committed a S last

/-- Votes alone place a position in the journal: nothing is asked of any writer's signed commit. -/
theorem votes_need_no_writer (inj : ChainInjective H) (reach : Reachable H d0 a) {S p t last : Nat}
    (installed : a.installed S = some t) (votes : Committed a S last) (within : p ≤ last) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p := by
  obtain ⟨g, gen, voters, quorum, accepted⟩ := votes
  exact journal_committed inj reach installed
    ⟨g, gen, voters, quorum, fun k present vote => Nat.le_trans within (accepted k present vote)⟩

/-- A position that signatures show committed is in the journal, unless its segment ended in a declared loss below it.
`above` says that the position is one of the segment's own. Every seal that production reads gives it: `VerifiedSeal::checked`
ensures that the batch fits the segment's range. -/
theorem shown_in_journal (inj : ChainInjective H) (reach : Reachable H d0 a) {S p : Nat} {claims : Claims}
    (faithful : Faithful a S claims) (above : ∀ g, a.gen S = some g → g.base ≤ p) (shown : claims.shown p) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p := by
  have inv := reachable_inv inj reach
  have ended : ∀ sr, a.sealed S = some sr → p ≤ sr.E → p ≤ (journal a).head := fun sr sealedAt within =>
    (journal_head_iff inv p).mpr (.inl (Nat.le_trans within (inv.history_agree sealedAt).2))
  rcases shown with ⟨c, member, reaches⟩ | ⟨T, base, commit, next, past, reaches⟩ | ⟨last, held, reaches⟩
  · rcases faithful.own c member (fun g gen => Nat.le_trans (above g gen) reaches) with
      ⟨sr, sealedAt, within⟩ | ⟨⟨t, installed⟩, committed⟩
    · exact .inl (ended sr sealedAt (Nat.le_trans reaches within))
    · exact votes_need_no_writer inj reach installed committed reaches
  · obtain ⟨sr, sealedAt, ends⟩ := faithful.next T base commit next reaches
    exact .inl (ended sr sealedAt (by omega))
  · obtain ⟨⟨t, installed⟩, votes⟩ := faithful.votes last held
    exact votes_need_no_writer inj reach installed votes reaches

/-- What the production `attests` answers for a frame whose decision commitment no longer opens: nothing when the header
commits to no decision, else whether signatures show the frame committed (link area `commit_evidence`). -/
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
