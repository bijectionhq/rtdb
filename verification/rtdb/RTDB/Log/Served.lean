import Logkeeper.Fold
import Logkeeper.Settlement

/-!
# The served log: a reader's claims and their revocations, as a Fold of its log

A process that reads a segment before its end is recorded keeps, for that
segment, the written record of its highest claim (`Settlement.Frontier.served`,
Rust `rtdb_log::served::ledger::ServedTail`). Since Phase 21 the claims live in a
log of the reader's own (`rtdb_log::served::journal::ServedLog`), whose records
are `Claim p`, `Kept e` and `Revoked f` (Rust `ServedRecord`). The reader's
state is the Fold of those records: `servedRun` is `Fold.machine step`, and
the incident feed is that Fold's incidents.

Each record carries what it decided, so the Fold alone judges every claim
(RTDB Phase 21 lane 09 H11a, lane 06 R9b). A settlement is decided against
the claim standing then, but its record is applied after whatever claims
were appended meanwhile. `Kept e` keeps only claims at or below `e`. A loss
is always recorded as `Revoked f` and judged by `Frontier.lossVerdict` on the
claim standing when it is applied, then on every later claim. An unpositioned
`Kept` decided against claim 6 under a loss at 7 would keep a claim 8
appended before it, with no incident: `Kept` was a second owner of the loss
verdict.

Laws, each over every schedule of records, from the shape laws only
(`Frontier.served_line`, `served_record`, `served_incidents`, `loss_line`,
`loss_incidents`, `Writer.record_stable`; `Fold.machine_invariant`,
`machine_checkpoint`, `machine_fixed`):

- `served_run_once` (the ServedTail run theorem): on every schedule of
  serves and settlements, the tail has raised exactly one incident if its
  claim was revoked, and none otherwise. Never two.
- `loss_bounds_claim`, `loss_above_revokes`, `claim_above_loss`,
  `claim_above_loss_once`: never zero. On every schedule, no claim above a
  recorded loss frontier stands: a `Revoked f` record revokes a standing
  claim above `f`, and a claim appended above a recorded `f` is revoked by
  its own step, with its one incident, whatever order the records came in.
- `revoked_absorbs`, `revoked_stays`: a revoked tail is final; a later claim
  (a replica or writer reading past the fence), a second `Revoked` (an
  ambiguous append sent again) or a `Kept` changes nothing.
- `served_restart`: a process that dies after any prefix of its log and
  replays it, then continues, is in the state of the process that never
  died, so the replayed feed is the feed it raised and the continuation
  raises only new incidents (`Fold.machine_checkpoint`). With
  `served_run_once` this is R-04a's process-death case as a theorem.
- `residual_run`, `residual_future`: the five-case residual of the
  one-line writer commutes with replay and every later observation.
- `residual_exact`, `residual_lower_bound`: on each nontrivial bounded
  carrier, one immediate query and at most one more record distinguish
  different residuals. Every correct deterministic representation
  contains an injection from the valid residuals.
- `walk_finds`: the end of a served segment is found on the head's lineage
  however many segments follow it (the loss-then-two-segments case), as long
  as every segment between sends the walk further back.

No definition of `Settlement` or `Fold` is unfolded here.
-/

set_option autoImplicit false

namespace RTDB.Log.Served

open _root_.Logkeeper.Settlement

/-- The written record of a claim on one segment: its one line holds the
claim `(p, ())` (`Frontier.served`). -/
abbrev ClaimRecord := Writer Unit (Nat × Unit)

/-- One record of the served log, for one tail. -/
inductive Event where
  /-- Appended before the reader serves position `p`. -/
  | claim (p : Nat)
  /-- The segment's surviving end keeps every claim through `through`. -/
  | kept (through : Nat)
  /-- A declared loss with frontier `f` ends the segment: every claim above
  `f`, standing or later, is revoked. -/
  | revoked (f : Nat)
  deriving DecidableEq, Repr

/-- One tail: its record (a fresh `start` while nothing is served), the
position a surviving end kept it through, and the recorded loss frontier. -/
structure Tail where
  w : ClaimRecord
  kept : Option Nat
  lost : Option Nat

/-- Nothing served yet. -/
def Tail.init : Tail := ⟨Writer.start () 1, none, none⟩

/-- The claim standing on the tail's line, if any. -/
def Tail.claim (t : Tail) : Option Nat :=
  match t.w.lines[0]? with
  | some (Verdict.decided c) => some c.1
  | _ => none

/-- Whether a loss revoked the claim. -/
def Tail.revoked (t : Tail) : Bool := decide (t.w.lines[0]? = some .revoked)

/-- A claim served now: written at once (`Frontier.served`). -/
def Tail.fresh (p : Nat) (kept : Option Nat) : Tail := ⟨Frontier.served () (p, ()), kept, none⟩

/-- The loss with frontier `f` recorded and judged on the standing claim
(`Frontier.lossVerdict`; Rust `State::judge_loss`). -/
def Tail.lose (t : Tail) (f : Nat) : Tail :=
  match t.claim with
  | some p => ⟨t.w.step Frontier.claimSpec 0 (Frontier.lossVerdict f (p, ())), t.kept, some f⟩
  | none => ⟨t.w, t.kept, some f⟩

/-- A higher claim served: a fresh record, judged at once by a loss already
recorded (Rust `State::step`). -/
def Tail.serve (t : Tail) (p : Nat) : Tail :=
  match t.lost with
  | some f => (Tail.fresh p t.kept).lose f
  | none => Tail.fresh p t.kept

/-- One step of the Fold (Rust `ServedLedger::apply`). -/
def step (t : Tail) (e : Event) : Tail :=
  match e with
  | .claim p =>
    if t.revoked then t
    else match t.claim with
      | some q => if p ≤ q then t else t.serve p
      | none => t.serve p
  | .kept e => if t.claim.isSome then ⟨t.w, some e, t.lost⟩ else t
  | .revoked f => if t.revoked || t.lost.isSome then t else t.lose f

/-- The served log's Fold. -/
def servedRun : Logkeeper.Fold.Fold Event (Tail → Tail) := Logkeeper.Fold.machine step

/-! ## The line a claim stands on -/

theorem Tail.line_of_claim {t : Tail} {p : Nat} (h : t.claim = some p) :
    t.w.lines[0]? = some (.decided (p, ())) := by
  unfold Tail.claim at h
  split at h
  · rename_i c hc
    obtain ⟨a, u⟩ := c
    cases u
    cases h
    exact hc
  · cases h

theorem Tail.not_revoked_of_claim {t : Tail} {p : Nat} (h : t.claim = some p) : t.revoked = false := by
  simp [Tail.revoked, Tail.line_of_claim h]

theorem Tail.claim_of_line {t : Tail} {p : Nat} (h : t.w.lines[0]? = some (.decided (p, ()))) :
    t.claim = some p := by
  simp [Tail.claim, h]

theorem Tail.claim_of_revoked {t : Tail} (h : t.revoked = true) : t.claim = none := by
  have hl : t.w.lines[0]? = some .revoked := by simpa [Tail.revoked] using h
  simp [Tail.claim, hl]

theorem Tail.fresh_claim (p : Nat) (k : Option Nat) : (Tail.fresh p k).claim = some p :=
  Tail.claim_of_line (Frontier.served_line (S := Unit) (α := Unit) () (p, ()))

/-! ## The invariant: one incident iff revoked, a standing claim is written,
and no standing claim is above a recorded loss -/

/-- The feed invariant of one tail. -/
abbrev Inv (t : Tail) : Prop :=
  t.w.incidents = (if t.revoked then [0] else []) ∧ (t.claim.isSome = true → t.w.record.isSome = true) ∧
    (∀ f p, t.lost = some f → t.claim = some p → p ≤ f)

theorem inv_init : Inv Tail.init := by
  refine ⟨?_, ?_, ?_⟩
  · simp [Tail.init, Tail.revoked, Writer.start_lines, Writer.start_incidents]
  · intro h
    simp [Tail.init, Tail.claim, Writer.start_lines] at h
  · intro f p hf
    simp [Tail.init] at hf

/-- A freshly served claim: written at once, its line decided, no incident
(`Frontier.served_record`, `served_line`, `served_incidents`). -/
theorem inv_fresh (p : Nat) (k : Option Nat) : Inv (Tail.fresh p k) := by
  have hclaim := Tail.fresh_claim p k
  refine ⟨?_, ?_, ?_⟩
  · rw [Tail.not_revoked_of_claim hclaim, ite_eq_right Bool.false_ne_true]
    exact Frontier.served_incidents (S := Unit) (α := Unit) () (p, ())
  · intro _
    simp [Tail.fresh, Frontier.served_record]
  · intro f q hf
    simp [Tail.fresh] at hf

/-- A declared loss recorded on a tail (`loss_line`, `loss_incidents`,
`Writer.record_stable`): above the frontier the standing claim is revoked
with its one incident; at or below it the claim stands. -/
theorem inv_lose (t : Tail) (f : Nat) (h : Inv t) : Inv (t.lose f) := by
  unfold Tail.lose
  split
  · rename_i p hc
    have held := Tail.line_of_claim hc
    have hinc : t.w.incidents = [] := by
      simp [h.1, Tail.not_revoked_of_claim hc]
    obtain ⟨r, hr⟩ := Option.isSome_iff_exists.mp (h.2.1 (by simp [hc]))
    have line := Frontier.loss_line Frontier.claimSpec t.w f 0 (p, ()) held
    have incs := Frontier.loss_incidents Frontier.claimSpec t.w hr f 0 (p, ()) held (by simp [hinc])
    have stable := Writer.record_stable Frontier.claimSpec t.w 0 (Frontier.lossVerdict f (p, ())) hr
    by_cases hpf : p ≤ f
    · have hl : (t.w.step Frontier.claimSpec 0 (Frontier.lossVerdict f (p, ()))).lines[0]? =
          some (.decided (p, ())) := by
        simpa [hpf] using line
      have hc' : Tail.claim ⟨t.w.step Frontier.claimSpec 0 (Frontier.lossVerdict f (p, ())), t.kept, some f⟩ =
          some p := Tail.claim_of_line hl
      refine ⟨?_, ?_, ?_⟩
      · simp [Tail.not_revoked_of_claim hc', incs, hinc, hpf]
      · intro _
        simp [stable]
      · intro g q hg hq
        obtain rfl : f = g := Option.some.inj hg
        rw [hc'] at hq
        cases hq
        exact hpf
    · have hl : (t.w.step Frontier.claimSpec 0 (Frontier.lossVerdict f (p, ()))).lines[0]? = some .revoked := by
        simpa [hpf] using line
      have hrv : Tail.revoked ⟨t.w.step Frontier.claimSpec 0 (Frontier.lossVerdict f (p, ())), t.kept, some f⟩ =
          true := by
        simp [Tail.revoked, hl]
      have hnone := Tail.claim_of_revoked hrv
      refine ⟨?_, ?_, ?_⟩
      · simp [hrv, incs, hinc, hpf]
      · intro hs
        simp [hnone] at hs
      · intro g q _ hq
        rw [hnone] at hq
        cases hq
  · rename_i hc
    have hc' : Tail.claim ⟨t.w, t.kept, some f⟩ = none := hc
    refine ⟨h.1, h.2.1, ?_⟩
    intro g q _ hq
    rw [hc'] at hq
    cases hq

theorem inv_serve (t : Tail) (p : Nat) : Inv (t.serve p) := by
  unfold Tail.serve
  split
  · exact inv_lose _ _ (inv_fresh _ _)
  · exact inv_fresh _ _

theorem inv_step (t : Tail) (e : Event) (h : Inv t) : Inv (step t e) := by
  cases e with
  | claim p =>
    simp only [step]
    split
    · exact h
    · split
      · split
        · exact h
        · exact inv_serve t p
      · exact inv_serve t p
  | kept e =>
    simp only [step]
    split
    · exact ⟨h.1, h.2.1, h.2.2⟩
    · exact h
  | revoked f =>
    simp only [step]
    split
    · exact h
    · exact inv_lose t f h

/-! ## The laws -/

/-- **The ServedTail run theorem.** On every schedule of records from a tail
that served nothing, the tail has raised exactly one incident if a loss
revoked its claim, and none otherwise. -/
theorem served_run_once (es : List Event) :
    (es.foldl step Tail.init).w.incidents = (if (es.foldl step Tail.init).revoked then [0] else []) :=
  (Logkeeper.Fold.machine_invariant step Inv inv_step es Tail.init inv_init).1

/-- A revoked tail is final: every record leaves it as it is. -/
theorem revoked_absorbs (t : Tail) (h : t.revoked = true) (e : Event) : step t e = t := by
  have hc := Tail.claim_of_revoked h
  cases e with
  | claim p => simp [step, h]
  | kept e => simp [step, hc]
  | revoked f => simp [step, h]

/-- A revoked tail stays as it is on every later schedule: a later claim, a
second `Revoked` or a `Kept` raises nothing (`Fold.machine_fixed`). -/
theorem revoked_stays (t : Tail) (h : t.revoked = true) (es : List Event) : es.foldl step t = t :=
  Logkeeper.Fold.machine_fixed step t (revoked_absorbs t h) es

/-- **No claim stands above a recorded loss.** On every schedule, whatever
order claims and settlements were appended in, a standing claim is at or
below the frontier of a loss recorded for its segment. -/
theorem loss_bounds_claim (es : List Event) {f p : Nat}
    (hl : (es.foldl step Tail.init).lost = some f) (hc : (es.foldl step Tail.init).claim = some p) : p ≤ f :=
  (Logkeeper.Fold.machine_invariant step Inv inv_step es Tail.init inv_init).2.2 f p hl hc

/-- A loss recorded on a standing claim above its frontier revokes it
(09's history `claim 6, claim 8, Revoked 7`: the claim at 8 stands when the
record is applied). -/
theorem loss_above_revokes (t : Tail) {f p : Nat} (hc : t.claim = some p) (hl : t.lost = none) (hp : f < p) :
    (step t (.revoked f)).revoked = true := by
  have hr := Tail.not_revoked_of_claim hc
  have hs : step t (.revoked f) = t.lose f := by
    simp [step, hr, hl]
  have line := Frontier.loss_line Frontier.claimSpec t.w f 0 (p, ()) (Tail.line_of_claim hc)
  rw [hs]
  simp [Tail.lose, hc, Tail.revoked, line, Nat.not_le.mpr hp]

/-- A claim served above a recorded loss frontier is revoked by its own step
(`claim 6, Revoked 7, claim 8`). -/
theorem claim_above_loss (t : Tail) (h : Inv t) {f p : Nat} (hl : t.lost = some f) (hp : f < p) :
    (step t (.claim p)).revoked = true := by
  by_cases hr : t.revoked = true
  · rw [revoked_absorbs t hr]
    exact hr
  · have hr' : t.revoked = false := by simpa using hr
    have hs : step t (.claim p) = t.serve p := by
      cases hc : t.claim with
      | none => simp [step, hr', hc]
      | some q =>
        have hq := h.2.2 f q hl hc
        have hpq : ¬ p ≤ q := by omega
        simp [step, hr', hc, hpq]
    have hfresh := Tail.fresh_claim p t.kept
    have line := Frontier.loss_line Frontier.claimSpec (Tail.fresh p t.kept).w f 0 (p, ())
      (Tail.line_of_claim hfresh)
    rw [hs]
    simp [Tail.serve, hl, Tail.lose, hfresh, Tail.revoked, line, Nat.not_le.mpr hp]

/-- **Never zero, by the record.** A claim appended above a recorded loss
frontier, after any schedule, raises its one incident. -/
theorem claim_above_loss_once (es : List Event) {f p : Nat}
    (hl : (es.foldl step Tail.init).lost = some f) (hp : f < p) :
    ((es ++ [Event.claim p]).foldl step Tail.init).w.incidents = [0] := by
  have inv := Logkeeper.Fold.machine_invariant step Inv inv_step es Tail.init inv_init
  have hrev : ((es ++ [Event.claim p]).foldl step Tail.init).revoked = true := by
    rw [List.foldl_append, List.foldl_cons, List.foldl_nil]
    exact claim_above_loss _ inv hl hp
  rw [served_run_once, ite_eq_left hrev]

/-- **Restart.** A process that replays the prefix `p` of its log and then
continues with `q` is in the state of the process that never died
(`Fold.machine_checkpoint`), so its feed is the uninterrupted feed. -/
theorem served_restart (p q : List Event) :
    q.foldl step (p.foldl step Tail.init) = (p ++ q).foldl step Tail.init :=
  (Logkeeper.Fold.machine_checkpoint step Tail.init p q).symm

/-- The extra revoked guard in settlement discovery is redundant on
replay. A fresh line is decided, and only loss can revoke it. -/
theorem no_loss_live (es : List Event) :
    (es.foldl step Tail.init).lost = none → (es.foldl step Tail.init).revoked = false := by
  have preserve : ∀ (t : Tail) (e : Event), (t.lost = none → t.revoked = false) →
      (step t e).lost = none → (step t e).revoked = false := by
    intro t e ih
    have loss (f : Nat) : (t.lose f).lost ≠ none := by
      unfold Tail.lose
      split <;> simp
    have fresh (p : Nat) : (t.serve p).lost = none → (t.serve p).revoked = false := by
      unfold Tail.serve
      split
      · simp [Tail.lose, Tail.fresh_claim]
      · exact fun _ => Tail.not_revoked_of_claim (Tail.fresh_claim _ _)
    cases e with
    | claim p =>
      simp only [step]
      split
      · exact ih
      · split
        · split
          · exact ih
          · exact fresh p
        · exact fresh p
    | kept e =>
      simp only [step]
      split <;> exact ih
    | revoked f =>
      simp only [step]
      split
      · exact ih
      · exact fun h => False.elim (loss f h)
  exact Logkeeper.Fold.machine_invariant step (fun t => t.lost = none → t.revoked = false)
    preserve es Tail.init (by simp [Tail.init, Tail.revoked, Writer.start_lines])

/-- RTDB reads both the pending settlement and the refusal frontier.
In particular, no incident yet does not mean no loss. -/
def Tail.pending (t : Tail) : Bool :=
  if t.lost.isSome then false else
    match t.claim, t.kept with
    | some p, some e => decide (e < p)
    | some _, none => true
    | none, _ => false

def Tail.observe (t : Tail) (atPos : Nat) :=
  (t.claim, t.revoked, t.pending, t.lost.filter (fun f => decide (f < atPos)), t.w.incidents)

/-! ## The minimal standing state of one tail

The ledger keeps its key, first base and ordered incident payloads separately.
The residual below replaces the entire writer and its shadowed keep. In
particular, loss before any claim survives with no invented claim or base.
The bounds below refer to raw positions in the journal. -/

inductive Residual where
  | empty
  | live (p : Nat)
  | kept (p through : Nat)
  | lost (claim : Option Nat) (frontier : Nat)
  | revoked (frontier : Nat)
  deriving DecidableEq, Repr

namespace Residual

/-- A keep exceeded by the current maximum cannot cover any later raise. -/
def cover (p : Nat) (k : Option Nat) : Residual :=
  match k with
  | some e => if p ≤ e then .kept p e else .live p
  | none => .live p

def judge (p f : Nat) : Residual :=
  if p ≤ f then .lost (some p) f else .revoked f

/-- Rust `State::step`, projecting away the separately returned incident. -/
def next (s : Residual) (e : Event) : Residual :=
  match s, e with
  | .revoked _, _ => s
  | .lost q f, .claim p =>
    match q with
    | some a => if p ≤ a then s else judge p f
    | none => judge p f
  | .lost .., _ => s
  | .empty, .claim p => .live p
  | .empty, .kept _ => .empty
  | .empty, .revoked f => .lost none f
  | .live q, .claim p => if p ≤ q then s else .live p
  | .kept q k, .claim p => if p ≤ q then s else cover p (some k)
  | .live q, .kept k | .kept q _, .kept k => cover q (some k)
  | .live q, .revoked f | .kept q _, .revoked f => judge q f

-- verus-spec: contract/src/served_ledger.rs standing ctors Open=live
-- ensured: contract/src/served_ledger.rs State::position
-- ensured: contract/src/served_ledger.rs ServedTail::standing
def claim : Residual → Option Nat
  | .live p | .kept p _ => some p
  | .lost q _ => q
  | _ => none

-- verus-spec: contract/src/served_ledger.rs frontier ctors Open=live
-- ensured: contract/src/served_ledger.rs State::loss
def frontier : Residual → Option Nat
  | .lost _ f | .revoked f => some f
  | _ => none

def wasRevoked : Residual → Bool
  | .revoked _ => true
  | _ => false

def pending : Residual → Bool
  | .live _ => true
  | _ => false

def observe (s : Residual) (p : Nat) :=
  (s.claim, s.wasRevoked, s.pending, s.frontier.filter (fun f => decide (f < p)),
    if s.wasRevoked then [0] else ([] : List Nat))

end Residual

def Tail.residual (t : Tail) : Residual :=
  match t.lost with
  | some f => if t.revoked then .revoked f else .lost t.claim f
  | none =>
    match t.claim with
    | some p => .cover p t.kept
    | none => .empty

/-- A keep cannot get ahead of the first claim. This condition matters:
an arbitrary malformed writer with a keep but no line would settle a later
claim that the empty residual leaves open. -/
theorem no_claim_no_keep (es : List Event) :
    (es.foldl step Tail.init).lost = none → (es.foldl step Tail.init).claim = none →
      (es.foldl step Tail.init).kept = none := by
  let ok (t : Tail) := t.lost = none → t.claim = none → t.kept = none
  have preserve : ∀ t e, ok t → ok (step t e) := by
    intro t e ih
    have served (p : Nat) : ok (t.serve p) := by
      unfold ok Tail.serve
      split <;> simp [Tail.lose, Tail.fresh_claim]
    cases e with
    | claim p =>
      simp only [step]
      split
      · exact ih
      · split
        · split
          · exact ih
          · exact served p
        · exact served p
    | kept k =>
      simp only [step]
      split
      · rename_i h
        intro _ hc
        change t.claim = none at hc
        simp [hc] at h
      · exact ih
    | revoked f =>
      simp only [step]
      split
      · exact ih
      · unfold ok Tail.lose
        split <;> simp
  exact Logkeeper.Fold.machine_invariant step ok preserve es Tail.init (fun _ _ => rfl)

private theorem loss_residual (t : Tail) (f : Nat) (hr : t.revoked = false) :
    (t.lose f).residual = match t.claim with
    | some p => Residual.judge p f
    | none => .lost none f := by
  cases hc : t.claim with
  | none =>
    simp only [Tail.lose, hc]
    change (if t.revoked then Residual.revoked f else .lost t.claim f) = _
    simp [hr, hc]
  | some p =>
    have line := Frontier.loss_line Frontier.claimSpec t.w f 0 (p, ()) (Tail.line_of_claim hc)
    simp only [Tail.lose, hc]
    by_cases h : p ≤ f <;>
      simp [Tail.residual, Tail.revoked, Tail.claim, line, Residual.judge, h]

private theorem serve_residual (t : Tail) (p : Nat) :
    (t.serve p).residual = match t.lost with
    | some f => Residual.judge p f
    | none => .cover p t.kept := by
  cases hl : t.lost with
  | none =>
    simp only [Tail.serve, hl, Tail.residual, show (Tail.fresh p t.kept).lost = none from rfl, Tail.fresh_claim]
    rfl
  | some f =>
    simp only [Tail.serve, hl]
    rw [loss_residual _ _ (Tail.not_revoked_of_claim (Tail.fresh_claim _ _)), Tail.fresh_claim]

private theorem cover_claim (q p : Nat) (k : Option Nat) :
    (Residual.cover q k).next (.claim p) =
      if p ≤ q then .cover q k else .cover p k := by
  cases k with
  | none => rfl
  | some e =>
    by_cases hq : q ≤ e
    · simp [Residual.cover, hq, Residual.next]
    · by_cases hp : p ≤ q
      · simp [Residual.cover, hq, Residual.next, hp]
      · have he : ¬ p ≤ e := by omega
        simp [Residual.cover, hq, Residual.next, hp, he]

private theorem cover_keep (q e : Nat) (k : Option Nat) :
    (Residual.cover q k).next (.kept e) = .cover q (some e) := by
  cases k with
  | none => rfl
  | some b =>
    by_cases h : q ≤ b <;> simp [Residual.cover, h, Residual.next]

private theorem cover_loss (q f : Nat) (k : Option Nat) :
    (Residual.cover q k).next (.revoked f) = .judge q f := by
  cases k with
  | none => rfl
  | some b =>
    by_cases h : q ≤ b <;> simp [Residual.cover, h, Residual.next]

private theorem keep_residual (t : Tail) (k : Nat) :
    (step t (.kept k)).residual = t.residual.next (.kept k) := by
  cases hc : t.claim with
  | none =>
    cases hl : t.lost <;> cases hr : t.revoked <;>
      simp [step, hc, Tail.residual, hl, hr, Residual.next]
  | some p =>
    have hr := Tail.not_revoked_of_claim hc
    have hc' : (Tail.mk t.w (some k) t.lost).claim = some p := hc
    have hr' : (Tail.mk t.w (some k) t.lost).revoked = false := hr
    simp only [step, hc, Option.isSome_some, ite_true, Tail.residual, hr, hc', hr']
    cases t.lost with
    | none => exact (cover_keep _ _ _).symm
    | some f => rfl

theorem residual_step (es : List Event) (e : Event) :
    let t := es.foldl step Tail.init
    (step t e).residual = t.residual.next e := by
  let t := es.foldl step Tail.init
  change (step t e).residual = t.residual.next e
  have live : t.lost = none → t.revoked = false := no_loss_live es
  have blank : t.lost = none → t.claim = none → t.kept = none := no_claim_no_keep es
  by_cases hr : t.revoked = true
  · rw [revoked_absorbs t hr]
    cases hl : t.lost with
    | none => exact absurd (live hl) (by simp [hr])
    | some f => simp [Tail.residual, hl, hr, Residual.next]
  have hr' : t.revoked = false := by simpa using hr
  cases e with
  | kept k => exact keep_residual t k
  | revoked f =>
    cases hl : t.lost with
    | some g => simp [step, Tail.residual, hl, hr', Residual.next]
    | none =>
      simp only [step, hr', hl, Option.isSome_none, Bool.or_self, Bool.false_eq_true, ite_false]
      rw [loss_residual t f hr']
      cases hc : t.claim with
      | none => simp [Tail.residual, hl, hc, Residual.next]
      | some p => simp [Tail.residual, hl, hc, cover_loss]
  | claim p =>
    cases hc : t.claim with
    | none =>
      simp only [step, hr', Bool.false_eq_true, ite_false, hc, serve_residual]
      cases hl : t.lost with
      | none => simp [Tail.residual, hl, hc, blank hl hc, Residual.cover, Residual.next]
      | some f => simp [Tail.residual, hl, hr', hc, Residual.next]
    | some q =>
      simp only [step, hr', Bool.false_eq_true, ite_false, hc]
      by_cases hp : p ≤ q
      · rw [ite_eq_left hp]
        cases hl : t.lost with
        | none => simp [Tail.residual, hl, hc, cover_claim, hp]
        | some f => simp [Tail.residual, hl, hr', hc, Residual.next, hp]
      · rw [ite_eq_right hp, serve_residual]
        cases hl : t.lost with
        | none => simp [Tail.residual, hl, hc, cover_claim, hp]
        | some f => simp [Tail.residual, hl, hr', hc, Residual.next, hp]

/-- Checkpointing any prefix to the residual preserves every continuation,
including a keep followed by a higher claim and a loss before any claim. -/
theorem residual_suffix (xs later : List Event) :
    ((xs ++ later).foldl step Tail.init).residual =
      later.foldl Residual.next (xs.foldl step Tail.init).residual := by
  induction later generalizing xs with
  | nil => simp
  | cons e es ih =>
    rw [show xs ++ e :: es = (xs ++ [e]) ++ es by simp, ih]
    simp only [List.foldl_append, List.foldl_cons, List.foldl_nil, residual_step]

theorem residual_run (es : List Event) :
    (es.foldl step Tail.init).residual = es.foldl Residual.next .empty := by
  have empty : Tail.init.residual = .empty := by
    simp [Tail.residual, Tail.init, Tail.claim, Writer.start_lines]
  simpa [empty] using residual_suffix [] es

/-- All public single-tail observations, including the incident count. -/
theorem residual_observe (es : List Event) (p : Nat) :
    (es.foldl step Tail.init).residual.observe p = (es.foldl step Tail.init).observe p := by
  let t := es.foldl step Tail.init
  change t.residual.observe p = t.observe p
  have feed : t.w.incidents = (if t.revoked then [0] else []) := served_run_once es
  cases hl : t.lost with
  | some f =>
    cases hr : t.revoked with
    | true =>
      simp [Tail.observe, feed, Tail.pending, Tail.residual, hl, hr, Tail.claim_of_revoked hr,
        Residual.observe, Residual.claim, Residual.wasRevoked, Residual.pending, Residual.frontier]
    | false =>
      simp [Tail.observe, feed, Tail.pending, Tail.residual, hl, hr,
        Residual.observe, Residual.claim, Residual.wasRevoked, Residual.pending, Residual.frontier]
  | none =>
    have hr : t.revoked = false := no_loss_live es hl
    cases hc : t.claim with
    | none =>
      simp [Tail.observe, feed, Tail.pending, Tail.residual, hl, hr, hc,
        Residual.observe, Residual.claim, Residual.wasRevoked, Residual.pending, Residual.frontier]
    | some q =>
      cases hk : t.kept with
      | none =>
        simp [Tail.observe, feed, Tail.pending, Tail.residual, hl, hr, hc, hk,
          Residual.cover, Residual.observe, Residual.claim, Residual.wasRevoked, Residual.pending, Residual.frontier]
      | some e =>
        by_cases h : q ≤ e <;>
          simp [Tail.observe, feed, Tail.pending, Tail.residual, hl, hr, hc, hk, h,
            Residual.cover, Residual.observe, Residual.claim, Residual.wasRevoked, Residual.pending, Residual.frontier] <;>
          omega

theorem residual_future (xs later : List Event) (p : Nat) :
    (later.foldl Residual.next (xs.foldl step Tail.init).residual).observe p =
      ((xs ++ later).foldl step Tail.init).observe p := by
  rw [← residual_suffix, residual_observe]

/-- Every raw field of a served journal record lies in the carrier. -/
def Event.within (n : Nat) : Event → Prop
  | .claim p | .kept p | .revoked p => p ≤ n

def Bounded (n : Nat) (es : List Event) : Prop := ∀ e ∈ es, e.within n

namespace Residual

/-- A revoked frontier must admit a strictly higher position.
At the top of the carrier a loss is still distinguishable from a keep. -/
def Valid (n : Nat) : Residual → Prop
  | .empty => True
  | .live p => p ≤ n
  | .kept p e => p ≤ e ∧ e ≤ n
  | .lost none f => f ≤ n
  | .lost (some p) f => p ≤ f ∧ f ≤ n
  | .revoked f => f < n

theorem valid_next {n : Nat} {s : Residual} {e : Event}
    (hs : s.Valid n) (he : e.within n) : (s.next e).Valid n := by
  cases s with
  | lost q f =>
    cases q <;> cases e <;> simp only [Valid] at hs <;> simp only [Event.within] at he <;>
      simp only [next, judge] <;> (repeat' split) <;> simp [Valid] <;> omega
  | _ =>
    cases e <;> simp only [Valid] at hs <;> simp only [Event.within] at he <;>
      simp only [next, cover, judge] <;> (repeat' split) <;> simp [Valid] <;> omega

theorem valid_suffix {n : Nat} {s : Residual} {es : List Event}
    (hs : s.Valid n) (h : Bounded n es) : (es.foldl next s).Valid n := by
  induction es generalizing s with
  | nil => exact hs
  | cons e es ih =>
    exact ih (valid_next hs (h e (by simp))) (fun a ha => h a (by simp [ha]))

/-- Every valid residual is reachable within two records. No states are
counted solely because the type can represent them. -/
def witness : Residual → List Event
  | .empty => []
  | .live p => [.claim p]
  | .kept p e => [.claim p, .kept e]
  | .lost none f => [.revoked f]
  | .lost (some p) f => [.revoked f, .claim p]
  | .revoked f => [.revoked f, .claim (f + 1)]

theorem reachable {n : Nat} {s : Residual} (h : s.Valid n) :
    Bounded n s.witness ∧ s.witness.length ≤ 2 ∧ s.witness.foldl next .empty = s := by
  cases s with
  | lost q f =>
    cases q <;> simp [Valid] at h <;> simp [Bounded, Event.within, witness, next, judge, h] <;> omega
  | _ =>
    simp [Valid] at h <;> simp [Bounded, Event.within, witness, next, cover, judge, h] <;> omega

/-- What the refusal query reveals at the maximum position. -/
def refusal (n : Nat) (s : Residual) := (s.observe n).2.2.2.1

/-- Refusal at the maximum hides a loss exactly at the maximum. Replaying a
loss at zero reveals whether a first loss was already recorded. This works
even with no standing claim, and requires no position larger than `n`. -/
def recoverLoss (n : Nat) (now after : Option Nat) : Option Nat :=
  match now with
  | some f => some f
  | none => if after.isSome then none else some n

theorem recover_loss {n : Nat} (hn : 0 < n) {s : Residual} (h : s.Valid n) :
    recoverLoss n (s.refusal n) ((s.next (.revoked 0)).refusal n) = s.frontier := by
  cases s with
  | empty => simp [recoverLoss, refusal, observe, frontier, next, hn]
  | live p | kept p _ =>
    by_cases hp : p ≤ 0 <;> simp [recoverLoss, refusal, observe, frontier, next, judge, hp, hn]
  | revoked f =>
    have hf : f < n := h
    simp [recoverLoss, refusal, observe, frontier, Option.filter, hf]
  | lost q f =>
    have hf : f ≤ n := by cases q <;> simp [Valid] at h <;> omega
    by_cases hlt : f < n
    · simp [recoverLoss, refusal, observe, frontier, Option.filter, hlt]
    · have eq : f = n := by omega
      simp [recoverLoss, refusal, observe, frontier, next, eq, Option.filter]

theorem probe_keep {p e : Nat} (h : p ≤ e) (x : Nat) :
    ((kept p e).next (.claim x)).pending = decide (e < x) := by
  by_cases hx : x ≤ p
  · have le := Nat.le_trans hx h
    simp [next, hx, pending, Nat.not_lt.mpr le]
  · by_cases he : x ≤ e <;> simp [next, hx, cover, he, pending] <;> omega

/-- The immediate answer, one zero loss, and one possible raise suffice.
In particular, no enumeration of arbitrary schedules is needed. -/
theorem distinguish {n : Nat} (hn : 0 < n) {a b : Residual}
    (ha : a.Valid n) (hb : b.Valid n)
    (now : a.observe n = b.observe n)
    (loss : (a.next (.revoked 0)).observe n = (b.next (.revoked 0)).observe n)
    (raise : ∀ x ≤ n, (a.next (.claim x)).observe n = (b.next (.claim x)).observe n) :
    a = b := by
  have hf : a.frontier = b.frontier := by
    rw [← recover_loss hn ha, ← recover_loss hn hb]
    unfold refusal
    rw [now, loss]
  have hc : a.claim = b.claim := congrArg Prod.fst now
  have hr : a.wasRevoked = b.wasRevoked := congrArg (fun z => z.2.1) now
  have hp : a.pending = b.pending := congrArg (fun z => z.2.2.1) now
  clear now loss
  cases a <;> cases b <;>
    simp [frontier, claim, wasRevoked, pending] at hf hc hr hp ⊢
  case kept.kept p e q k =>
    obtain ⟨hpe, hen⟩ := ha
    obtain ⟨hqk, hkn⟩ := hb
    have test (x : Nat) (hx : x ≤ n) : decide (e < x) = decide (k < x) := by
      rw [← probe_keep hpe, ← probe_keep hqk]
      exact congrArg (fun z => z.2.2.1) (raise x hx)
    have h₁ := test e hen
    have h₂ := test k hkn
    simp at h₁ h₂
    exact ⟨hc, Nat.le_antisymm h₁ h₂⟩
  all_goals simp_all

end Residual

/-- Equality under every bounded continuation, for one tail with the key,
base and feed payload kept outside this comparison. -/
def Equivalent (n : Nat) (xs ys : List Event) : Prop :=
  ∀ (later : List Event), Bounded n later → ∀ p ≤ n,
    ((xs ++ later).foldl step Tail.init).observe p =
      ((ys ++ later).foldl step Tail.init).observe p

theorem residual_valid {n : Nat} {xs : List Event} (hx : Bounded n xs) :
    (xs.foldl step Tail.init).residual.Valid n := by
  rw [residual_run]
  exact Residual.valid_suffix (by trivial) hx

/-- An exact quotient, over any nontrivial finite carrier including
the shipped `u64` range. The separating probes never exceed the bound. -/
theorem residual_exact {n : Nat} (hn : 0 < n) {xs ys : List Event}
    (hx : Bounded n xs) (hy : Bounded n ys) :
    Equivalent n xs ys ↔
      (xs.foldl step Tail.init).residual = (ys.foldl step Tail.init).residual := by
  constructor
  · intro equiv
    have same (later : List Event) (h : Bounded n later) :
        (later.foldl Residual.next (xs.foldl step Tail.init).residual).observe n =
          (later.foldl Residual.next (ys.foldl step Tail.init).residual).observe n := by
      rw [residual_future, residual_future]
      exact equiv later h n (Nat.le_refl n)
    apply Residual.distinguish hn (residual_valid hx) (residual_valid hy)
    · exact same [] (by simp [Bounded])
    · exact same [.revoked 0] (by simp [Bounded, Event.within])
    · intro x h
      exact same [.claim x] (by simp [Bounded, Event.within, h])
  · intro h later _ p _
    rw [← residual_future, ← residual_future, h]

/-- Every deterministic implementation correct on each bounded prefix
must represent every valid residual distinctly. No assumption about
correct continuations from an arbitrary state is required. -/
theorem residual_lower_bound {n : Nat} (hn : 0 < n) {σ : Type}
    (start : σ) (advance : σ → Event → σ)
    (answer : σ → Nat → Option Nat × Bool × Bool × Option Nat × List Nat)
    (correct : ∀ es, Bounded n es → ∀ p ≤ n,
      answer (es.foldl advance start) p = (es.foldl step Tail.init).observe p) :
    Function.Injective (fun r : {r : Residual // r.Valid n} => r.val.witness.foldl advance start) := by
  intro a b same
  obtain ⟨ha, _, ea⟩ := Residual.reachable a.property
  obtain ⟨hb, _, eb⟩ := Residual.reachable b.property
  have eq : Equivalent n a.val.witness b.val.witness := by
    intro later hl p hp
    have append {es : List Event} (h : Bounded n es) : Bounded n (es ++ later) := by
      intro e he
      rcases List.mem_append.mp he with left | right
      · exact h e left
      · exact hl e right
    rw [← correct _ (append ha) p hp, ← correct _ (append hb) p hp,
      List.foldl_append, List.foldl_append, show a.val.witness.foldl advance start =
        b.val.witness.foldl advance start from same]
  have h := (residual_exact hn ha hb).mp eq
  rw [residual_run, residual_run, ea, eb] at h
  exact Subtype.ext h

/-! The served-log cursor counts journal positions, including records
for other tails. Work over the actual update operation as a parameter so
the equality covers the entire ledger, including incident order. A feed
error, an empty page while short, or failed decode ends the input here.
Page boundaries between decoded rows make no transition. -/
namespace Replay

variable {Row State : Type}

/-- Exactly the remaining number of positions below the fenced base.
Never inspect the next generation, even on a page straddling the cut. -/
def scan (applyRow : State → Row → State) (next : Nat) (s : State) :
    Nat → List (Nat × Row) → Option State
  | 0, _ => some s
  | _ + 1, [] => none
  | n + 1, (atPos, row) :: rest =>
    if atPos = next then scan applyRow (next + 1) (applyRow s row) n rest else none

/-- The full decoded vector used for comparison, with its exact LSNs. -/
def numbered (next : Nat) : List Row → List (Nat × Row)
  | [] => []
  | row :: rest => (next, row) :: numbered (next + 1) rest

/-- Successful publication supplies the contiguous prefix itself.
Neither completeness nor a preselected recovered image is a premise. -/
theorem complete (applyRow : State → Row → State) (next n : Nat)
    (s out : State) (input : List (Nat × Row))
    (ok : scan applyRow next s n input = some out) :
    ∃ (rows : List Row) (extra : List (Nat × Row)), rows.length = n ∧ input = numbered next rows ++ extra ∧
      out = rows.foldl applyRow s := by
  induction n generalizing next s input with
  | zero =>
    simp only [scan, Option.some.injEq] at ok
    exact ⟨[], input, rfl, rfl, ok.symm⟩
  | succ n ih =>
    cases input with
    | nil => simp [scan] at ok
    | cons entry rest =>
      obtain ⟨pos, row⟩ := entry
      simp only [scan] at ok
      split at ok
      · rename_i h
        subst pos
        obtain ⟨rows, extra, len, tail, folded⟩ := ih _ _ _ ok
        exact ⟨row :: rows, extra, by simp [len], by simp only [numbered, List.cons_append, tail], folded⟩
      · contradiction

/-- Every later prefix, including another reopen at a different cut,
observes the same state as replaying all records from the beginning. -/
theorem future (applyRow : State → Row → State) (next : Nat) (s : State)
    (rows later : List Row) (extra : List (Nat × Row)) :
    (scan applyRow next s rows.length (numbered next rows ++ extra)).map
      (fun recovered => later.foldl applyRow recovered) =
      some ((rows ++ later).foldl applyRow s) := by
  induction rows generalizing next s with
  | nil => rfl
  | cons row rest ih =>
    simpa [numbered, scan] using ih (next + 1) (applyRow s row)

/-- The sealed prefix replayed directly into the residual, followed by
any later records, agrees with the full writer on all observations. -/
theorem retained (prior later : List Event) (p : Nat) (extra : List (Nat × Event)) :
    (scan Residual.next 1 .empty prior.length (numbered 1 prior ++ extra)).map
      (fun s => (later.foldl Residual.next s).observe p) =
      some (((prior ++ later).foldl step Tail.init).observe p) := by
  have eq := future Residual.next 1 .empty prior later extra
  rw [← residual_observe, residual_run]
  simpa [Function.comp_def] using congrArg (Option.map (fun s => s.observe p)) eq

/-- A skipped second position could carry the only loss. A successful
self-seal at the same cursor has no such unseen interval. -/
theorem gap_control :
    scan step 1 Tail.init 2 [(1, .claim 8), (3, .kept 8)] = none ∧
    scan step 2 Tail.init 0 [(3, .kept 8)] = some Tail.init := by
  constructor <;> rfl

end Replay

/-- **Restart raises each revocation once.** The feed after any restart is
one incident iff the claim was revoked. -/
theorem restart_once (p q : List Event) :
    (q.foldl step (p.foldl step Tail.init)).w.incidents =
      (if (q.foldl step (p.foldl step Tail.init)).revoked then [0] else []) := by
  rw [served_restart]
  exact served_run_once (p ++ q)

/-- The returning-quorum history in RTDB r88. Once the journal records
the certified loss, a restart and any later suffix leave no standing claim
and exactly one incident. Certificate collection precedes this projection. -/
theorem restarted_loss_history (prior later : List Event) {p f : Nat}
    (hc : (prior.foldl step Tail.init).claim = some p)
    (hl : (prior.foldl step Tail.init).lost = none) (above : f < p) :
    let replay := (prior ++ [Event.revoked f]).foldl step Tail.init
    (later.foldl step replay).claim = none ∧ (later.foldl step replay).w.incidents = [0] := by
  have hr : ((prior ++ [Event.revoked f]).foldl step Tail.init).revoked = true := by
    rw [List.foldl_append, List.foldl_cons, List.foldl_nil]
    exact loss_above_revokes _ hc hl above
  dsimp only
  rw [revoked_stays _ hr later, served_run_once _, ite_eq_left hr]
  exact ⟨Tail.claim_of_revoked hr, rfl⟩

/-- Dropping the loss from durable replay preserves the very claim the
history must remove, even with no later traffic. -/
theorem missing_loss_control (prior : List Event) {p : Nat}
    (hc : (prior.foldl step Tail.init).claim = some p) :
    (([] : List Event).foldl step (prior.foldl step Tail.init)).claim ≠ none := by
  rw [List.foldl_nil, hc]
  simp

/-- The caller awaiting a loss settlement and the incident observer
distinguish the very next journal position. An unchanged local claim
cannot justify adopting a later writer without reading that interval. -/
theorem unseen_loss (prior : List Event) {p f : Nat}
    (hc : (prior.foldl step Tail.init).claim = some p)
    (hl : (prior.foldl step Tail.init).lost = none) (above : f < p) :
    let before := prior.foldl step Tail.init
    let after := (prior ++ [Event.revoked f]).foldl step Tail.init
    before.claim ≠ after.claim ∧ before.w.incidents = [] ∧ after.w.incidents = [0] := by
  obtain ⟨gone, incident⟩ := restarted_loss_history prior [] hc hl above
  simp only [List.foldl_nil] at gone incident
  dsimp only
  refine ⟨?_, ?_, incident⟩
  · rw [hc, gone]
    simp
  · simp [served_run_once, no_loss_live prior hl]

/-! ## The lineage walk

A loss rewinds positions to its frontier, so a later segment's base is no end
of an earlier one. The walk reads the head's lineage back, segment by
segment, and stops at the first record that names the served segment's end
(Rust `TailEnd::{of, of_predecessor, of_basis}`); `Before` sends it one
segment further back. -/

/-- What one step of the lineage says of the served segment. -/
inductive Judge where
  | before
  | through (end_ : Nat)
  | lost (frontier : Nat)
  deriving DecidableEq, Repr

/-- The first decisive step of a lineage, read from the head back. -/
def walk : List Judge → Option Judge
  | [] => none
  | .before :: rest => walk rest
  | j :: _ => some j

/-- However many segments follow the loss (the woken one, sealed, then any
number of successors), the walk reaches the loss of the served segment. -/
theorem walk_finds (n f : Nat) (rest : List Judge) :
    walk (List.replicate n .before ++ .lost f :: rest) = some (.lost f) := by
  induction n with
  | zero => rfl
  | succ n ih => exact ih

end RTDB.Log.Served
