import RTDB.Log.Contract
import Datum.Settlement

set_option autoImplicit false
set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
# RTDB's settlements as instances of `Datum.Settlement`

`spec/log.allium` `UnknownAppendSettlesLive`.
The writer retains claims in `rust/crates/writer/src/home_log.rs` and `LogSeat::settle_claims` asks
`Writer::settle` in `rust/crates/log/src/writer.rs` for Logkeeper's verdict.
The correspondence of that verdict with the packet judgment below is a backend obligation.
Other settlement sites include
`rust/crates/history/src/settle.rs` (`logkeeper_law::record_at`); `rust/crates/erase-ledger/src/purge.rs`
`PurgeEvidence::record_at`; `rust/crates/erasure/src/passes/collection.rs` `prune_settled_disposing_children` and
`rust/crates/reclaim-ledger/src/collection.rs` `finish_disposal`.

Every decision here is settled from evidence read later, so it is a verdict in the one information order
`Datum.Settlement.Verdict` (`pending < decided d < revoked`), never a private outcome type:

1. **An unknown append claim.** A recovery's claim is `Verdict Append.Decision`, joined from every answer it reads
   (`step`, `claim_mono`, `run_claim_mono`). A live `Resumed` with authority is `decided admitted` and is exactly what
   `Append.settle` decides from a quorum holding the claim's packet (`resumed_is_settle`); under quorum intersection no
   later read lowers it (`resumed_never_retracted`, from `Append.settle_mono`), so a later declared loss raises it to
   `revoked`, never to `excluded` (`a_lost_reply_that_landed_settles_once`). The recovered end is judged over the
   verdict (`endAgrees`), and at the top it requires only what the loss frontier still promises
   (`revoked_agrees_iff`, from `Frontier.covered_iff`).
2. **The live path's laws are corollaries** of that instance (formerly `RTDB.Log.LiveSettle`, archived):
   `continues_only_when_every_sent_batch_is_held`, `a_fenced_member_stops_the_live_path`,
   `fences_only_after_witnessed_advance`, `the_first_round_sets_the_wait`, `the_deadline_is_kept`,
   `progress_given_witnessed_advance` (X-17 restated as progress given a witnessed time advance; X-20 supplies the
   round) and `nothing_acknowledged_while_undecided`, each at least as strong as before. Acknowledging reads the
   order: only `decided admitted` acknowledges.
3. **Records that wait.** The purge receipt (`timed`, `recordAt_is_ready_stamp`), the disposing-child hold
   (`holdSpec`), the recovered end (`endSpec`) and a cold manifest's erase settlement (`coldSpec`, `coldSettle`) are
   `Settlement.Writer` instances: written only when every line is
   proved, dated by the latest proof, write-once derived (`Writer.record_stable`), and a line revoked after writing
   raises one incident (`Writer.incident_once`).

The undecided wait (`seat.rs` `UNDECIDED_WAIT`, here `wait`) bears on progress only; its arithmetic (`upper + wait`
against a witnessed lower bound) is `Datum.WitnessedTime`'s `Witness.arm` and `Witness.passed`, owned by the time
instance.
-/

namespace RTDB.Log.Settle

open Datum.Settlement

/-! ## The live round (`Stamps::judge_live`, `law::live_resume`) -/

/-- One member's signed position in the live round: fenced or open, the end it accepted, and whether that end
    is on the writer's chain. -/
structure Stamp where
  fenced : Bool
  accepted : Nat
  onChain : Bool
  deriving DecidableEq, Repr

/-- The member holds exactly the writer's frontier, open and on its chain: what `Stamps::judge_live` counts. -/
def atFrontier (frontier : Nat) (m : Stamp) : Bool :=
  !m.fenced && m.onChain && m.accepted == frontier

/-- The member holds every batch ending at or before `last` on the writer's chain (K1). -/
def holds (last : Nat) (m : Stamp) : Bool :=
  !m.fenced && m.onChain && decide (last ≤ m.accepted)

/-- How many distinct members of the round hold the frontier. -/
def holding (frontier : Nat) (r : List Stamp) : Nat :=
  (r.filter (atFrontier frontier)).length

/-- How many members of the round hold the batch ending at `last`. -/
def heldBy (last : Nat) (r : List Stamp) : Nat :=
  (r.filter (holds last)).length

/-- `law::live_resume`'s `Resume`: no member fenced, none beyond the frontier, a quorum at it. -/
def resumes (quorum frontier : Nat) (r : List Stamp) : Bool :=
  !(r.any (·.fenced)) && !(r.any fun m => decide (frontier < m.accepted)) &&
    decide (quorum ≤ holding frontier r)

/-- What a recovery reads from the writer's live settlement. -/
inductive Answer where
  /-- `Resumed`, with the seat's own re-check of the cell fences and the head's tenure. -/
  | resumed (authority : Bool)
  /-- `Undecided`, with the round's keeper-witnessed interval. -/
  | undecided (lower upper : Nat)
  /-- A round no quorum answered. -/
  | unanswered
  /-- `Corrupted`: the evidence contradicts the claim. -/
  | corrupted
  /-- Every other answer (`Fenced` among them): the fence path at once. -/
  | other
  deriving DecidableEq, Repr

/-- The answer a round yields for a seat with or without its authority. -/
def answer (quorum frontier : Nat) (r : List Stamp) (authority : Bool) (lower upper : Nat) : Answer :=
  if resumes quorum frontier r then .resumed authority else .undecided lower upper

/-- What one live answer proves of the claim, in the settlement order. A `Resumed` the seat cannot act on (no
    authority) proves nothing to it; only `Corrupted` and an authorized `Resumed` decide. -/
def Answer.verdict : Answer → Verdict Append.Decision
  | .resumed true => .decided .admitted
  | .resumed false => .pending
  | .undecided _ _ => .pending
  | .unanswered => .pending
  | .corrupted => .decided .corrupted
  | .other => .pending

/-! ## The recovery: a settlement of one claim, and the route it takes while the claim is pending -/

/-- Where a recovery goes while its claim is pending: it waits on the live path, takes the fence path
    (`UnknownAppendResealsInPlace`), or is displaced (the head or a cell fence names another writer). -/
inductive Route where
  | waiting
  | fencing
  | displaced
  deriving DecidableEq, Repr

/-- A recovery: its claim's verdict, its route, and the deadline the stand keeps across retries
    (`Stand::undecided`). -/
structure State where
  claim : Verdict Append.Decision
  route : Route
  deadline : Option Nat
  deriving DecidableEq, Repr

def start : State := ⟨.pending, .waiting, none⟩

/-- The recovery still waits on the live path: its claim is pending and it has not left. -/
def State.Waits (s : State) : Prop := s.claim = .pending ∧ s.route = .waiting

instance (s : State) : Decidable s.Waits := inferInstanceAs (Decidable (_ ∧ _))

/-- An `Undecided` round: the first one sets the deadline `upper + wait`; only a witnessed lower bound at or past
    it fences. -/
def onUndecided (wait : Nat) (s : State) (lower upper : Nat) : State :=
  if s.deadline.getD (upper + wait) ≤ lower then
    { s with route := .fencing, deadline := some (s.deadline.getD (upper + wait)) }
  else
    { s with deadline := some (s.deadline.getD (upper + wait)) }

/-- The route an answer sends a recovery on. -/
def turn (wait : Nat) (s : State) : Answer → State
  | .resumed true => s
  | .resumed false => { s with route := .displaced }
  | .undecided lower upper => onUndecided wait s lower upper
  | .unanswered => if s.deadline.isSome then s else { s with route := .fencing }
  | .corrupted => s
  | .other => { s with route := .fencing }

/-- One answer: the route it takes, and the claim joined with what the answer proves (`Writer.step`'s join). -/
def step (wait : Nat) (s : State) (a : Answer) : State :=
  { turn wait s a with claim := Verdict.join s.claim a.verdict }

/-- One recovery's rounds, in order, while it waits. -/
def run (wait : Nat) : State → List Answer → State
  | s, [] => s
  | s, a :: as => if s.Waits then run wait (step wait s a) as else s

/-- What the writer may acknowledge: only a claim the order decides admitted (`Roll::Resumed`). -/
def acknowledge (s : State) : Bool := decide (s.claim = .decided .admitted)

/-! ### The instance law: monotone in evidence -/

/-- No answer lowers the claim (`Writer.lines_mono`). -/
theorem claim_mono (wait : Nat) (s : State) (a : Answer) : Verdict.le s.claim (step wait s a).claim :=
  Verdict.le_join_left s.claim a.verdict

theorem run_claim_mono (wait : Nat) : ∀ (s : State) (as : List Answer), Verdict.le s.claim (run wait s as).claim
  | s, [] => Verdict.le_refl _
  | s, a :: as => by
    by_cases hw : s.Waits
    · simp only [run, hw, ↓reduceIte]
      exact Verdict.le_trans (claim_mono wait s a) (run_claim_mono wait _ as)
    · simp only [run, hw, ↓reduceIte]
      exact Verdict.le_refl _

/-! ### The live path's laws, as corollaries -/

theorem atFrontier_holds {frontier last : Nat} (hl : last ≤ frontier) (m : Stamp)
    (h : atFrontier frontier m = true) : holds last m = true := by
  simp only [atFrontier, holds, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at h ⊢
  exact ⟨h.1, by rw [h.2]; exact hl⟩

theorem filter_length_mono {p q : Stamp → Bool} (h : ∀ m, p m = true → q m = true) :
    ∀ r : List Stamp, (r.filter p).length ≤ (r.filter q).length
  | [] => Nat.le_refl _
  | m :: r => by
    have ih := filter_length_mono h r
    by_cases hp : p m = true
    · rw [List.filter_cons_of_pos hp, List.filter_cons_of_pos (h m hp), List.length_cons, List.length_cons]
      exact Nat.succ_le_succ ih
    · rw [List.filter_cons_of_neg hp]
      by_cases hq : q m = true
      · rw [List.filter_cons_of_pos hq, List.length_cons]
        exact Nat.le_succ_of_le ih
      · rw [List.filter_cons_of_neg hq]
        exact ih

theorem held_of_resumes {quorum frontier last : Nat} {r : List Stamp}
    (h : resumes quorum frontier r = true) (hl : last ≤ frontier) : quorum ≤ heldBy last r := by
  have hq : quorum ≤ holding frontier r := by
    simp only [resumes, Bool.and_eq_true, decide_eq_true_eq] at h
    exact h.2
  exact Nat.le_trans hq (filter_length_mono (atFrontier_holds hl) r)

/-- A member that answered fenced stops the live path, however many others hold the frontier. -/
theorem a_fenced_member_stops_the_live_path {quorum frontier : Nat} {r : List Stamp}
    (h : r.any (·.fenced) = true) : resumes quorum frontier r = false := by
  simp [resumes, h]

/-- A pending claim is decided admitted by a `Resumed` only with the seat's authority. -/
theorem resumes_only_with_authority {wait : Nat} {s : State} {authority : Bool} (hs : s.claim = .pending)
    (h : (step wait s (.resumed authority)).claim = .decided .admitted) : authority = true := by
  cases authority with
  | true => rfl
  | false => simp [step, Answer.verdict, hs, Verdict.join] at h

/-- The writer continues on its segment (its claim decided admitted) only when a quorum held every batch it sent,
    through its frontier, and the seat still held its authority (D9.1, D9.3). -/
theorem continues_only_when_every_sent_batch_is_held {wait quorum frontier last lower upper : Nat}
    {r : List Stamp} {authority : Bool} {s : State} (hs : s.Waits)
    (h : (step wait s (answer quorum frontier r authority lower upper)).claim = .decided .admitted)
    (hl : last ≤ frontier) : authority = true ∧ quorum ≤ heldBy last r := by
  by_cases hr : resumes quorum frontier r = true
  · simp only [answer, hr, ↓reduceIte] at h
    exact ⟨resumes_only_with_authority hs.1 h, held_of_resumes hr hl⟩
  · simp [answer, hr, step, Answer.verdict, hs.1, Verdict.join] at h

/-- An undecided round fences only once its witnessed lower bound reaches the stand's deadline. -/
theorem fences_only_after_witnessed_advance {wait lower upper : Nat} {s : State} (hs : s.route = .waiting)
    (h : (onUndecided wait s lower upper).route = .fencing) : s.deadline.getD (upper + wait) ≤ lower := by
  by_cases hc : s.deadline.getD (upper + wait) ≤ lower
  · exact hc
  · simp [onUndecided, hc, hs] at h

/-- The first undecided round sets the deadline `wait` past its own witnessed upper bound, and does not fence. -/
theorem the_first_round_sets_the_wait {wait lower upper : Nat} {s : State} (hd : s.deadline = none)
    (hw : 0 < wait) (hi : lower ≤ upper) :
    (onUndecided wait s lower upper).deadline = some (upper + wait) ∧
      (onUndecided wait s lower upper).route = s.route := by
  have hn : ¬ upper + wait ≤ lower := by omega
  simp [onUndecided, hd, hn]

/-- A later round keeps the deadline the first one set: a retry continues the same wait. -/
theorem the_deadline_is_kept {wait lower upper d : Nat} {s : State} (hd : s.deadline = some d) :
    (onUndecided wait s lower upper).deadline = some d := by
  by_cases hc : d ≤ lower <;> simp [onUndecided, hd, hc]

theorem run_stopped (wait : Nat) {s : State} (h : ¬ s.Waits) : ∀ as, run wait s as = s
  | [] => rfl
  | _ :: _ => by simp only [run, h, ↓reduceIte]

/-- Progress given a witnessed time advance (the X-17 restatement): from a waiting recovery whose deadline is
    `d`, over any undecided rounds, one whose witnessed lower bound reaches `d` makes the recovery fence.
    Nothing here assumes the host scheduler is fair; X-20 supplies the round. -/
theorem progress_given_witnessed_advance (wait d : Nat) :
    ∀ (rounds : List (Nat × Nat)) (s : State), s.Waits → s.deadline = some d →
      (∃ x ∈ rounds, d ≤ x.1) →
      (run wait s (rounds.map fun x => Answer.undecided x.1 x.2)).route = .fencing
  | [], _, _, _, hex => by simp at hex
  | x :: rounds, s, hs, hd, hex => by
    simp only [List.map_cons, run, hs, ↓reduceIte]
    by_cases hx : d ≤ x.1
    · have hf : (step wait s (.undecided x.1 x.2)).route = .fencing := by
        simp [step, turn, onUndecided, hd, hx]
      have hstop : ¬ (step wait s (.undecided x.1 x.2)).Waits := fun hw => by
        have e := hw.2.symm.trans hf
        cases e
      rw [run_stopped wait hstop]
      exact hf
    · have hex' : ∃ y ∈ rounds, d ≤ y.1 := by
        obtain ⟨y, hy, hdy⟩ := hex
        rcases List.mem_cons.mp hy with rfl | hy
        · exact absurd hdy hx
        · exact ⟨y, hy, hdy⟩
      refine progress_given_witnessed_advance wait d rounds _ (And.intro ?_ ?_) ?_ hex'
      · simp [step, Answer.verdict, hs.1, Verdict.join]
      · simp [step, turn, onUndecided, hd, hx, hs.2]
      · simp [step, turn, onUndecided, hd, hx]

/-- Nothing that depends on an unknown claim is acknowledged while the recovery waits (D10). -/
theorem nothing_acknowledged_while_undecided {s : State} (h : s.Waits) : acknowledge s = false := by
  simp [acknowledge, h.1]

/-! ### The live answer is `Append.settle`'s, and is never retracted -/

/-- The evidence a live `Resumed` establishes for every sent claim (`law::AppendEvidence::Live(LiveQuorum::Own)`):
    the head still names the origin and a quorum holds the claim's own packet (K1 at the frontier). -/
def liveFacts : Append.Evidence := .live .own

/-- An authorized `Resumed` decides exactly what `law::settle_append` decides from that evidence. -/
theorem resumed_is_settle : (Append.settle liveFacts).verdict = (Answer.resumed true).verdict := by decide

/-- Under quorum intersection, no later read of the claim lowers a live admission. -/
theorem resumed_never_retracted (g : Append.Evidence) (hle : liveFacts.le g)
    (hc : Append.Coherent liveFacts g = true) :
    Verdict.le (Answer.resumed true).verdict (Append.settle g).verdict := by
  rw [← resumed_is_settle]
  exact Append.settle_mono liveFacts g hle hc

/-- Scenario 2: a lost reply that landed is settled once. Every later read of a claim a live round admitted
    answers `admitted` or, after a declared loss, `lost` (the top): never `excluded` or `undecided`. -/
theorem a_lost_reply_that_landed_settles_once (g : Append.Evidence) (hle : liveFacts.le g)
    (hc : Append.Coherent liveFacts g = true) : Append.settle g = .admitted ∨ Append.settle g = .lost := by
  revert hle hc
  rcases g with _ | (_ | _ | (_ | _)) | (_ | _ | _) <;> decide

/-! ### The recovered end, judged over the verdict (`seat.rs` `settlement_agrees`, which asks `judgeClaim`) -/

/-- A read's answer in the order; a read that reached no evidence (`none`) is pending, and a read
    that found contradicting evidence answers `some .corrupted`. -/
def readVerdict : Option Append.Settled → Verdict Append.Decision
  | some s => s.verdict
  | none => .pending

/-- Whether a recovered `end_` agrees with the claim `[at_, last]` as its verdict decides it.
    `through` is the installed cut's end an exclusion names; `covered` is `LostClaim::covered`. -/
def endAgrees (v : Verdict Append.Decision) (through : Option Nat) (covered : Bool) (at_ last end_ : Nat) : Bool :=
  match v with
  | .pending => false
  | .decided .admitted => decide (last ≤ end_)
  | .decided .excluded => through == some end_ && decide (end_ < at_)
  | .decided .corrupted => false
  | .revoked => !covered || decide (last ≤ end_)

/-- A historical loss judgment cannot reopen a seat. Every packet needs its own decision. -/
def releases (end_ : Nat) (packet : Nat × Nat × Verdict Append.Decision × Option Nat) : Bool :=
  match packet with
  | (at_, last, .decided d, through) => endAgrees (.decided d) through false at_ last end_
  | _ => false

theorem release_requires_each_packet (end_ : Nat)
    (packets : List (Nat × Nat × Verdict Append.Decision × Option Nat))
    (ok : packets.all (releases end_) = true) :
    ∀ p ∈ packets, releases end_ p = true :=
  List.all_eq_true.mp ok

/-- A verified reply retained before unlocking already has an admission.
Any coherent recovery snapshot which releases this packet must therefore
cover its end, even if the owner drops the reply after the snapshot. -/
theorem verified_release {v : Verdict Append.Decision} {first last end_ : Nat}
    {through : Option Nat} (later : Verdict.le (.decided .admitted) v)
    (ok : releases end_ (first, last, v, through) = true) :
    v = .decided .admitted ∧ last ≤ end_ := by
  rcases Verdict.decided_le later with admitted | revoked
  · subst v
    exact ⟨rfl, of_decide_eq_true ok⟩
  · subst v
    simp [releases] at ok

/-- Exclusion is possible only for an uncertain packet on the installed path.
This version uses the native guard directly, without a monotonicity premise. -/
def retainedRelease (verified installed : Bool) (sentEpoch currentEpoch end_ first last : Nat)
    (v : Verdict Append.Decision) (through : Option Nat) : Bool :=
  sentEpoch == currentEpoch && releases end_ (first, last, v, through) &&
    (through.isNone || (installed && !verified))

theorem retained_verified_admitted {installed : Bool} {sent current end_ first last : Nat}
    {v : Verdict Append.Decision} {through : Option Nat}
    (ok : retainedRelease true installed sent current end_ first last v through = true) :
    sent = current ∧ v = .decided .admitted ∧ last ≤ end_ := by
  cases v with
  | pending | revoked => simp [retainedRelease, releases] at ok
  | decided d =>
    cases d <;> cases through <;>
      simp [retainedRelease, releases, endAgrees] at ok ⊢ <;> exact ok

/-- The immediate installed successor supplies both the decision and the
end. The native match only has to discriminate custody on exclusion.
A live end from another observation cannot use this simplification. -/
theorem installed_release (verified : Bool) (sent current first last end_ : Nat) (own : Bool) :
    let result := Append.settle (.installed (.read end_ first last own))
    retainedRelease verified true sent current end_ first last result.verdict
      (if result = .excluded then some end_ else none) =
      (sent == current && match result with
        | .admitted => true
        | .excluded => !verified
        | _ => false) := by
  by_cases before : end_ < first
  · simp [Append.CutEnd.read, before, Append.settle, Append.Settled.verdict,
      retainedRelease, releases, endAgrees]
  by_cases split : end_ < last
  · simp [Append.CutEnd.read, before, split, Append.settle, Append.Settled.verdict,
      retainedRelease, releases, endAgrees]
  cases own <;> simp [Append.CutEnd.read, before, split, Nat.le_of_not_lt split, Append.settle,
    Append.Settled.verdict, retainedRelease, releases, endAgrees]

/-! ### The judgment of one retained claim (`log/src/seat/settlement.rs` `judge`) -/

/-- What the settlement of one packet found. -/
inductive Found where
  | admitted
  | excluded
  | lost (covered : Bool)
  | contradicted
  | unread
  deriving DecidableEq, Repr

/-- Where it was read: beside a live end, or from the end that the first successor recorded. -/
inductive Seen where
  | live (through : Nat)
  | rolled
  deriving DecidableEq, Repr

inductive Judged where
  | agrees
  | contradicts
  | fenced
  | unsettled
  deriving DecidableEq, Repr

/-- `judge_spec`, the contract of `judge`. Link area `append_settlement` ties the two. -/
def judgeClaim (acknowledged : Bool) (last : Nat) (seen : Seen) (found : Found) : Judged :=
  match found with
  | .admitted => (match seen with
    | .live through => if through < last then .contradicts else .agrees
    | .rolled => .agrees)
  | .excluded => (match seen with
    | .live _ => .contradicts
    | .rolled => if acknowledged = true then .contradicts else .agrees)
  | .lost covered => (match seen with
    | .live through => if covered = true ∧ through < last then .contradicts else .fenced
    | .rolled => .contradicts)
  | .contradicted => .contradicts
  | .unread => .unsettled

/-- How `settlement_agrees` reads an answer of Logkeeper. `covered` is `LostClaim::covered`. -/
def foundOf (covered : Bool) : Append.Settled → Found
  | .lost => .lost covered
  | .excluded => .excluded
  | .admitted => .admitted
  | .undecided => .unread
  | .corrupted => .contradicted

/-- **An acknowledged packet that agrees was admitted**, and a live end covers it. The seat never goes on over an
acknowledged packet that comes back as excluded. -/
theorem acknowledged_agrees {last : Nat} {seen : Seen} {found : Found}
    (ok : judgeClaim true last seen found = .agrees) :
    found = .admitted ∧ ∀ through, seen = .live through → last ≤ through := by
  cases found with
  | admitted =>
    cases seen with
    | live at_ =>
      by_cases short : at_ < last
      · simp [judgeClaim, short] at ok
      · refine ⟨rfl, ?_⟩
        intro through same
        cases same
        exact Nat.not_lt.mp short
    | rolled =>
      refine ⟨rfl, ?_⟩
      intro through same
      cases same
  | excluded => cases seen <;> simp [judgeClaim] at ok
  | lost covered =>
    cases seen with
    | live at_ =>
      simp only [judgeClaim] at ok
      split at ok <;> cases ok
    | rolled => simp [judgeClaim] at ok
  | contradicted => simp [judgeClaim] at ok
  | unread => simp [judgeClaim] at ok

/-- Beside a live end, the claim agrees exactly when `releases` lets the packet go. -/
theorem live_is_release (acknowledged covered : Bool) (at_ last end_ : Nat) (settled : Append.Settled) :
    judgeClaim acknowledged last (.live end_) (foundOf covered settled) = .agrees ↔
      releases end_ (at_, last, settled.verdict, none) = true := by
  cases settled with
  | lost =>
    constructor
    · intro ok
      simp only [judgeClaim, foundOf] at ok
      split at ok <;> cases ok
    · intro ok
      simp [releases, Append.Settled.verdict] at ok
  | admitted =>
    by_cases short : end_ < last
    · simp [judgeClaim, foundOf, releases, endAgrees, Append.Settled.verdict, short, Nat.not_le.mpr short]
    · simp [judgeClaim, foundOf, releases, endAgrees, Append.Settled.verdict, short, Nat.not_lt.mp short]
  | excluded => simp [judgeClaim, foundOf, releases, endAgrees, Append.Settled.verdict]
  | undecided => simp [judgeClaim, foundOf, releases, endAgrees, Append.Settled.verdict]
  | corrupted => simp [judgeClaim, foundOf, releases, endAgrees, Append.Settled.verdict]

/-- From the end of the first successor, the claim agrees exactly when `retainedRelease` lets the packet go. The seat
settles on the stand that sent the packet, so the two epochs are one. -/
theorem rolled_is_release (verified own covered : Bool) (sent first last end_ : Nat) :
    judgeClaim verified last .rolled
        (foundOf covered (Append.settle (.installed (.read end_ first last own)))) = .agrees ↔
      retainedRelease verified true sent sent end_ first last
        (Append.settle (.installed (.read end_ first last own))).verdict
        (if Append.settle (.installed (.read end_ first last own)) = .excluded then some end_ else none) = true := by
  have released : retainedRelease verified true sent sent end_ first last
      (Append.settle (.installed (.read end_ first last own))).verdict
      (if Append.settle (.installed (.read end_ first last own)) = .excluded then some end_ else none) =
      (sent == sent && match Append.settle (.installed (.read end_ first last own)) with
        | .admitted => true
        | .excluded => !verified
        | _ => false) := installed_release verified sent sent first last end_ own
  rw [released]
  generalize Append.settle (.installed (.read end_ first last own)) = settled
  cases settled <;> cases verified <;> simp [judgeClaim, foundOf]

/-- Project the Stand vector to one exact expectation on one opening.
Each matching entry contributes its verified bit. Keep the tail so a
duplicate would remain observable, including after a cancelled roll. -/
def retainPacket : List Bool → Bool → List Bool
  | [], verified => [verified]
  | old :: rest, verified => (old || verified) :: rest

/-- Raw delivery and ordered observation remove one verified entry.
The unknown latch is sampled under the same lock as the removal. -/
def observePacket (unknown : Bool) (entries : List Bool) : List Bool :=
  if unknown then entries else entries.erase true

/-- Merge a sequence of evidence for this packet, including restoration
of matching snapshot entries. The empty opening owes nothing. -/
theorem retain_packet_once (evidence : List Bool) :
    evidence.foldl retainPacket [] =
      if evidence = [] then [] else [evidence.any id] := by
  have step (tail : List Bool) (old : Bool) :
      tail.foldl retainPacket [old] = [old || tail.any id] := by
    induction tail generalizing old with
    | nil => simp
    | cons b tail ih => simp [retainPacket, ih, Bool.or_assoc]
  cases evidence with
  | nil => rfl
  | cons b tail => simp [retainPacket, step]

/-- A verified snapshot can race an observation and another uncertainty
report. Its restoration keeps exactly one verified obligation. Only a
matching admission can discharge it through settlement. -/
theorem restored_verified (reports : List Bool) (end_ first last sent current : Nat)
    (v : Verdict Append.Decision) (through : Option Nat) :
    let restored := retainPacket (reports.foldl retainPacket (observePacket false [true])) true
    observePacket true restored = [true] ∧
    ((observePacket true restored).all (fun verified =>
      retainedRelease verified true sent current end_ first last v through) = true →
      sent = current ∧ v = .decided .admitted ∧ last ≤ end_) := by
  have once : observePacket true
      (retainPacket (reports.foldl retainPacket (observePacket false [true])) true) = [true] := by
    change retainPacket (reports.foldl retainPacket []) true = [true]
    rw [retain_packet_once]
    split <;> simp [retainPacket]
  dsimp only
  refine ⟨once, ?_⟩
  rw [once]
  intro ok
  apply retained_verified_admitted (installed := true) (first := first) (through := through)
  simpa using ok

theorem cancelled_roll_control :
    observePacket false [true] = [] ∧
    observePacket true (retainPacket [false] true) = [true] ∧
    observePacket true (retainPacket [true] false) = [true] ∧
    observePacket false [true, true] = [true] := by decide

theorem same_end_different_custody :
    retainedRelease false true 3 3 5 6 7 (.decided .excluded) (some 5) = true ∧
    retainedRelease true true 3 3 5 6 7 (.decided .excluded) (some 5) = false ∧
    retainedRelease false false 3 3 5 6 7 (.decided .excluded) (some 5) = false ∧
    retainedRelease true true 3 4 7 6 7 (.decided .admitted) none = false := by decide

theorem split_cannot_release (at_ last end_ : Nat) (starts : at_ ≤ end_) (short : end_ < last)
    (v : Verdict Append.Decision) (through : Option Nat) :
    releases end_ (at_, last, v, through) = false := by
  cases v with
  | decided d => cases d <;> simp [releases, endAgrees, Nat.not_le.mpr short, Nat.not_lt.mpr starts]
  | pending | revoked => rfl

theorem earliest_only_loses_a_packet :
    releases 7 (1, 3, .decided .admitted, none) = true ∧
    [(1, 3, .decided .admitted, none), (4, 7, .pending, none)].all (releases 7) = false := by
  decide

/-- A claim once admitted is never later judged by an exclusion's end: the order puts only `revoked` above it. -/
theorem admitted_never_excluded {v : Verdict Append.Decision} (h : Verdict.le (.decided .admitted) v) :
    v ≠ .decided .excluded := by
  rcases Verdict.decided_le h with e | e <;> subst e <;> decide

/-- At the top, a recovered end owes exactly what the loss frontier still promises (`Frontier.covered_iff`): if
    every position of the claim survives the loss, the end covers the claim; otherwise nothing. -/
theorem revoked_agrees_iff (at_ last frontier end_ : Nat) (h : at_ ≤ last) :
    endAgrees .revoked none (decide (last ≤ frontier)) at_ last end_ = true ↔
      ((∀ q, at_ ≤ q → q ≤ last → q ≤ frontier) → last ≤ end_) := by
  rw [Frontier.covered_iff at_ last frontier h]
  by_cases hf : last ≤ frontier <;> by_cases he : last ≤ end_ <;> simp [endAgrees, hf, he]

/-! ## Records that wait -/

/-- A line proved at a time: the purge receipt's surface lines and the settled disposal's leases. -/
def timed : Spec Nat := ⟨fun _ => true, id⟩

@[simp] theorem timed_proves (t : Nat) : timed.proves t = true := rfl

@[simp] theorem timed_time (t : Nat) : timed.time t = t := rfl

/-- A line as the Rust record reads it: `none` while owed. -/
def line : Option Nat → Verdict Nat
  | none => .pending
  | some t => .decided t

/-- `logkeeper_law::record_at` (`rtdb_history::settle::record_at`, `PurgeEvidence::record_at`): `none` while a line is
    owed, else the latest time. The Rust fold joins from the left; `max` is associative and commutative, so it is
    this right fold. -/
def recordAt : List (Option Nat) → Option Nat
  | [] => some 0
  | l :: ls => match l, recordAt ls with
    | some a, some b => some (max a b)
    | _, _ => none

/-- The Rust record is the Settlement record: ready exactly when every line is proved, dated by `Spec.stamp`. -/
theorem recordAt_is_ready_stamp : ∀ ls : List (Option Nat),
    recordAt ls = (timed.ready (ls.map line)).map timed.stamp
  | [] => rfl
  | none :: ls => by simp [recordAt, line, Spec.ready, Spec.proof]
  | some a :: ls => by
    have ih := recordAt_is_ready_stamp ls
    cases h : timed.ready (ls.map line) with
    | none => simp [recordAt, ih, h, line, Spec.ready, Spec.proof]
    | some ps => simp [recordAt, ih, h, line, Spec.ready, Spec.proof, Spec.stamp]

/-- Scenario 3, the purge receipt: on every schedule, a written receipt is dated no earlier than any line's proof. -/
theorem purge_receipt_never_precedes_a_line (n : Nat) (es : List (Nat × Verdict Nat)) {r : Record Unit Nat}
    (h : (Writer.run timed (Writer.start () n) es).record = some r) : ∀ p ∈ r.proofs, p ≤ r.at_ :=
  fun p hp => (Writer.never_dated_before_a_proof timed () n es h p hp).2

/-- The evidence a disposing-child hold on a parent waits for (`prune_settled_disposing_children`). -/
inductive Disposal where
  /-- The child's disposal settled (`disposal_settled`). -/
  | settled (at_ : Nat)
  /-- Neither a child nor a preparation is visible. This supplies no settlement. -/
  | gone (at_ : Nat)
  /-- The child is absent, but a disposal was admitted and has not settled (a crash between `lineage::remove` and
      `finish_disposal`). -/
  | absentPrepared (at_ : Nat)
  deriving DecidableEq, Repr

/-- Only the named child’s settled disposal proves the hold’s line. -/
def holdSpec : Spec Disposal :=
  ⟨fun | .settled _ => true | .gone _ | .absentPrepared _ => false, fun | .settled t | .gone t | .absentPrepared t => t⟩

theorem release_requires_settled_child (d : Disposal) :
    holdSpec.proves d = true ↔ ∃ t, d = .settled t := by
  cases d <;> simp [holdSpec]

/-- Physical row at the lease key. The closed key carries no deadline.
The open list projects the current scopes to their witnessed deadlines.
Zero denotes the bottom deadline in this order model. -/
inductive LeaseRow where
  | absent
  | accepting (deadlines : List Nat) (pending : List Nat)
  | closed
  deriving DecidableEq

inductive LeaseEvent where
  | witness (until_ : Nat)
  | register (segment : Nat)
  | seal
  | unchanged

/-- Linearized writes only. A failed conditional write or a journal sweep stutters. -/
def LeaseRow.step : LeaseRow → LeaseEvent → LeaseRow
  | .closed, _ => .closed
  | .absent, .register id => .accepting [] [id]
  | .absent, .witness u => .accepting [u] []
  | .accepting ds ps, .register id => .accepting ds (if id ∈ ps then ps else ps ++ [id])
  | .accepting ds ps, .witness u => .accepting (u :: ds) ps
  | .absent, .seal | .accepting _ [], .seal => .closed
  | row, _ => row

theorem sealed_survives_sweep (events : List LeaseEvent) :
    events.foldl LeaseRow.step .closed = .closed := by
  induction events with
  | nil => rfl
  | cons event rest ih => exact ih

theorem registration_blocks_seal (ds : List Nat) (id : Nat) :
    ((LeaseRow.accepting ds []).step (.register id)).step .seal =
      .accepting ds [id] := by simp [LeaseRow.step]

/-- Same Ready and Settled in both histories. Only the occupied name
rejects a create sent before disposal observed absence. -/
theorem forgetting_admits_delayed_create (id : Nat) :
    LeaseRow.closed.step (.register id) = .closed ∧
    LeaseRow.absent.step (.register id) = .accepting [] [id] := ⟨rfl, rfl⟩

def LeaseRow.latest : LeaseRow → Nat
  | .accepting ds _ => ds.foldr max 0
  | .absent | .closed => 0

/-- Cut of the conditional write after the successful Ready join.
Conflict ends this attempt. A retry samples the winning row anew. -/
inductive SealWrite where
  | stopped
  | conflict (winner : LeaseRow)
  | replyLost
  | returned
  deriving DecidableEq

def sealResult (row : LeaseRow) (write : SealWrite) : LeaseRow × Bool :=
  match row with
  | .closed => (.closed, true)
  | .accepting _ (_ :: _) => (row, false)
  | .absent | .accepting _ [] =>
    match write with
    | .stopped => (row, false)
    | .conflict winner => (winner, false)
    | .replyLost => (row.step .seal, false)
    | .returned => (row.step .seal, true)

/-- The durable Ready join precedes the conditional write. Later raises
(including one by a rival finisher) are visible on the final fresh read. -/
def readAfterSeal (ready : Nat) (row : LeaseRow) (laterRaise : Nat) : Nat :=
  max (max ready row.latest) laterRaise

theorem lost_seal_reopens_at_join (ds : List Nat) (ready : Nat) :
    let row := LeaseRow.accepting ds []
    let raised := readAfterSeal ready row 0
    sealResult row .replyLost = (.closed, false) ∧
    sealResult .closed .stopped = (.closed, true) ∧
    readAfterSeal raised .closed 0 = max ready row.latest := by
  simp [sealResult, LeaseRow.step, readAfterSeal, LeaseRow.latest]

theorem late_claim_invalidates_seal :
    sealResult .absent (.conflict (.accepting [300] [])) = (.accepting [300] [], false) ∧
    250 < readAfterSeal 200 (.accepting [300] []) 0 := by decide

/-- Each cut names one attempt. A failure before Ready is durable cannot
reach the conditional write. A missing final read cannot publish. -/
structure ChildCut where
  settled : Option Nat
  ready : Option Nat
  tombstones : List Nat
  finalRetirement : Bool
  registered : Bool
  roots : List Nat
  row : LeaseRow
  write : SealWrite
  journalsSwept : Bool
  laterRaise : Nat
  publicationObserved : Bool

def finishChild (c : ChildCut) : Disposal :=
  match c.settled, c.ready with
  | some deadline, _ => .settled deadline
  | none, none => .gone 0
  | none, some deadline =>
    if c.tombstones.isEmpty && !c.finalRetirement && !c.registered &&
        c.roots.isEmpty && (sealResult c.row c.write).2 && c.journalsSwept && c.publicationObserved
    then .settled (readAfterSeal deadline c.row c.laterRaise)
    else .absentPrepared deadline

theorem prepared_child_release (c : ChildCut) (deadline : Nat)
    (fresh : c.settled = none) (prepared : c.ready = some deadline) :
    holdSpec.proves (finishChild c) = true ↔
      c.tombstones = [] ∧ c.finalRetirement = false ∧ c.registered = false ∧
      c.roots = [] ∧ (sealResult c.row c.write).2 = true ∧ c.journalsSwept = true ∧
      c.publicationObserved = true := by
  rw [release_requires_settled_child]
  simp only [finishChild, fresh, prepared]
  split <;> simp_all [and_assoc]

theorem release_after_lost_reply (c : ChildCut) (deadline : Nat)
    (reread : c.settled = some deadline) :
    holdSpec.proves (finishChild c) = true := by
  simp [finishChild, reread, holdSpec]

theorem returned_seal_closed (row : LeaseRow) (write : SealWrite)
    (returned : (sealResult row write).2 = true) :
    (sealResult row write).1 = .closed := by
  cases row with
  | closed => rfl
  | absent => cases write <;> simp_all [sealResult, LeaseRow.step]
  | accepting ds ps => cases ps <;> cases write <;> simp_all [sealResult, LeaseRow.step]

theorem prepared_deadline_covers_late_leases (c : ChildCut) (deadline published : Nat)
    (fresh : c.settled = none) (prepared : c.ready = some deadline)
    (issued : finishChild c = .settled published) :
    deadline ≤ published ∧ c.row.latest ≤ published ∧
      ∀ later : List LeaseEvent, later.foldl LeaseRow.step
        (sealResult c.row c.write).1 = .closed := by
  have released : holdSpec.proves (finishChild c) = true := by simp [issued, holdSpec]
  obtain ⟨_, _, _, _, returned, _, _⟩ := (prepared_child_release c deadline fresh prepared).mp released
  rw [returned_seal_closed c.row c.write returned]
  simp only [finishChild, fresh, prepared] at issued
  split at issued
  · cases issued
    unfold readAfterSeal
    exact ⟨Nat.le_trans (Nat.le_max_left deadline c.row.latest) (Nat.le_max_left ..),
      Nat.le_trans (Nat.le_max_right deadline c.row.latest) (Nat.le_max_left ..), sealed_survives_sweep⟩
  · contradiction

theorem published_covers_each_scope (c : ChildCut) (deadline published d : Nat)
    (fresh : c.settled = none) (prepared : c.ready = some deadline)
    (issued : finishChild c = .settled published)
    (ds ps : List Nat) (observed : c.row = .accepting ds ps) (held : d ∈ ds) :
    d ≤ published := by
  have bound := (prepared_deadline_covers_late_leases c deadline published fresh prepared issued).2.1
  rw [observed] at bound
  refine Nat.le_trans ?_ bound
  change d ≤ ds.foldr max 0
  clear bound observed
  induction ds with
  | nil => simp at held
  | cons u rest ih =>
    simp only [List.mem_cons] at held
    cases held with
    | inl same => subst d; exact Nat.le_max_left _ _
    | inr later => exact Nat.le_trans (ih later) (Nat.le_max_right _ _)

/-- Ready at 200 alone would release at 250. After the lost response,
the same empty fence with the raised Ready still holds the reader. -/
theorem sealed_name_alone_cannot_decide_expiry :
    let briefRow := LeaseRow.accepting [200] []
    let extended := LeaseRow.accepting [300] []
    sealResult briefRow .replyLost = sealResult extended .replyLost ∧
    readAfterSeal 200 briefRow 0 < 250 ∧ ¬ readAfterSeal 200 extended 0 < 250 := by decide

/-- Scenario 3, the disposing-child hold: a released hold rests only on proving evidence. -/
theorem hold_released_only_on_evidence (n : Nat) (es : List (Nat × Verdict Disposal)) {r : Record Unit Disposal}
    (h : (Writer.run holdSpec (Writer.start () n) es).record = some r) : ∀ p ∈ r.proofs, holdSpec.proves p = true :=
  fun p hp => (Writer.never_dated_before_a_proof holdSpec () n es h p hp).1

/-- What a recovery's installed cut offers the claim it settles. -/
structure Cut where
  end_ : Nat
  claim : Verdict Append.Decision
  through : Option Nat
  covered : Bool
  installed : Nat
  deriving DecidableEq, Repr

/-- The recovered end (`Seat::install_settled`) is written only from a cut that agrees with the claim. -/
def endSpec (at_ last : Nat) : Spec Cut :=
  ⟨fun c => endAgrees c.claim c.through c.covered at_ last c.end_, fun c => c.installed⟩

/-- Scenario 3, the recovered end: a written end agrees with the claim's settlement on every schedule. -/
theorem recovered_end_agrees (at_ last n : Nat) (es : List (Nat × Verdict Cut)) {r : Record Unit Cut}
    (h : (Writer.run (endSpec at_ last) (Writer.start () n) es).record = some r) :
    ∀ c ∈ r.proofs, endAgrees c.claim c.through c.covered at_ last c.end_ = true :=
  fun c hc => (Writer.never_dated_before_a_proof (endSpec at_ last) () n es h c hc).1

/-! ### A cold manifest's erase settlement

`spec/erasure.allium` `SettleColdErasure`; `rust/crates/catalog/src/publish_record.rs` `ColdEraseSettlement::settle` (the
one decider, over `logkeeper_law::record_at`) and `judge_successor` (`fold-core/src/publish_rule.rs`);
`rust/crates/erasure/src/settlement.rs` `ProgressCoverage::lines` (`Coverage.line`);
`rust/crates/maintenance/src/jobs/domain/cold_erasure.rs` `build_cold_erasure`. -/

/-- What the erase job recorded for one erase a cold manifest's settlement waits on: the keeper-witnessed time a pass
    whose audit passed settled it (`EraseEvidence::settled`), and whether the erase was asked about every file of the
    settling database: a pass covered it (`EraseProgress::Covered`), and no root of it that owes the erase a job is left
    unjudged (`asked_step::asked_at`, Verus area `cold_line`). -/
structure Coverage where
  settled : Option Nat
  covered : Bool
  deriving DecidableEq, Repr

/-- The line `ProgressCoverage::lines` reads: proved at the audit's time only for a covering audit, else owed. -/
def Coverage.line (c : Coverage) : Option Nat := if c.covered then c.settled else none

/-- `ColdEraseSettlement::settle` over the lines: the settlement's date, `none` while any line is owed. -/
def coldSettle (cs : List Coverage) : Option Nat := recordAt (cs.map Coverage.line)

/-- A proved line is a covering audit's, dated by its witnessed time. -/
def coldSpec : Spec Coverage := ⟨fun c => c.covered && c.settled.isSome, fun c => c.settled.getD 0⟩

/-- A written record's date bounds every line, and every line is proved. -/
theorem recordAt_bounds (ls : List (Option Nat)) :
    ∀ t, recordAt ls = some t → ∀ l ∈ ls, ∃ s, l = some s ∧ s ≤ t := by
  induction ls with
  | nil => intro t _ l hl; simp at hl
  | cons l ls ih =>
    intro t h l' hl'
    cases l with
    | none => simp [recordAt] at h
    | some a =>
      cases hr : recordAt ls with
      | none => simp [recordAt, hr] at h
      | some b =>
        have hab : max a b = t := by simpa [recordAt, hr] using h
        rcases List.mem_cons.mp hl' with rfl | hm
        · exact ⟨a, rfl, hab ▸ Nat.le_max_left a b⟩
        · obtain ⟨s, hs, hsb⟩ := ih b hr l' hm
          exact ⟨s, hs, hab ▸ Nat.le_trans hsb (Nat.le_max_right a b)⟩

/-- The time component of `SettledPurge::from_wire` is read before a consumer selects
    surface lines. Dropping regional statements from the projection cannot make an
    unfinished or late statement admissible. -/
theorem settled_purge_bounds_both_inventories (surfaces losses : List (Option Nat))
    {recorded observed : Nat} (dated : recordAt (surfaces ++ losses) = some recorded)
    (visible : recorded ≤ observed) :
    ∀ l, l ∈ surfaces ∨ l ∈ losses → ∃ t, l = some t ∧ t ≤ observed := by
  intro l member
  obtain ⟨t, settled, le⟩ := recordAt_bounds _ recorded dated l (List.mem_append.mpr member)
  exact ⟨t, settled, Nat.le_trans le visible⟩

/-- Erasing the order into set membership is lossless only after admission.
    This applies to issuer positions and to the full retained projection identity. -/
theorem canonical_evidence_unique {α : Type} {r : α → α → Prop}
    (asym : ∀ a b, r a b → r b a → False)
    (xs ys : List α) (left : xs.Pairwise r) (right : ys.Pairwise r)
    (same : ∀ x, x ∈ xs ↔ x ∈ ys) : xs = ys := by
  induction xs generalizing ys with
  | nil =>
    cases ys with
    | nil => rfl
    | cons b bs => exact False.elim (List.not_mem_nil ((same b).mpr (by simp)))
  | cons a as' ih =>
    cases ys with
    | nil => exact False.elim (List.not_mem_nil ((same a).mp (by simp)))
    | cons b bs =>
      obtain ⟨lessA, orderedA⟩ := List.pairwise_cons.mp left
      obtain ⟨lessB, orderedB⟩ := List.pairwise_cons.mp right
      have head : a = b := by
        rcases List.mem_cons.mp ((same a).mp (by simp)) with eq | ha
        · exact eq
        rcases List.mem_cons.mp ((same b).mpr (by simp)) with eq | hb
        · exact eq.symm
        exact False.elim (asym a b (lessA b hb) (lessB a ha))
      subst b
      apply congrArg (List.cons a)
      apply ih bs orderedA orderedB
      intro x
      by_cases eq : x = a
      · subst x
        exact iff_of_false (fun h => asym a a (lessA a h) (lessA a h))
          (fun h => asym a a (lessB a h) (lessB a h))
      · simpa only [List.mem_cons, eq, false_or] using same x

/-- A deadline covers the exact reconstructed stamp iff it covers every surface and regional
    statement. The reverse implication excludes padding the recorded time with observation. -/
theorem purge_deadline_iff (surfaces losses : List (Option Nat)) {recorded deadline : Nat}
    (dated : recordAt (surfaces ++ losses) = some recorded) :
    recorded ≤ deadline ↔ ∀ l, l ∈ surfaces ∨ l ∈ losses → ∃ t, l = some t ∧ t ≤ deadline := by
  refine ⟨settled_purge_bounds_both_inventories surfaces losses dated, ?_⟩
  intro covered
  have bound : ∀ (ls : List (Option Nat)) (stamp : Nat), recordAt ls = some stamp →
      (∀ l ∈ ls, ∃ t, l = some t ∧ t ≤ deadline) → stamp ≤ deadline := by
    intro ls
    induction ls with
    | nil =>
      intro stamp h _
      have hzero : 0 = stamp := by simpa [recordAt] using h
      exact hzero ▸ Nat.zero_le deadline
    | cons l ls ih =>
      intro stamp h allLines
      obtain ⟨a, rfl, ha⟩ := allLines l (by simp)
      cases hr : recordAt ls with
      | none => simp [recordAt, hr] at h
      | some b =>
        have hab : max a b = stamp := by simpa [recordAt, hr] using h
        have hb := ih b hr (fun v hv => allLines v (List.mem_cons_of_mem _ hv))
        exact hab ▸ Nat.max_le.mpr ⟨ha, hb⟩
  exact bound _ _ dated (fun l hl => covered l (List.mem_append.mp hl))

/-- The Rust decision is the Settlement record over the lines (`recordAt_is_ready_stamp`). -/
theorem coldSettle_is_ready_stamp (cs : List Coverage) :
    coldSettle cs = (timed.ready ((cs.map Coverage.line).map line)).map timed.stamp :=
  recordAt_is_ready_stamp _

/-- Scenario 4: a settlement is written only when every erase's audit covered the database and settled, and it is dated
    no earlier than any of them. -/
theorem cold_settlement_never_precedes_a_line {cs : List Coverage} {t : Nat} (h : coldSettle cs = some t) :
    ∀ c ∈ cs, c.covered = true ∧ ∃ s, c.settled = some s ∧ s ≤ t := by
  intro c hc
  obtain ⟨s, hs, hst⟩ := recordAt_bounds _ t h c.line (List.mem_map.mpr ⟨c, hc, rfl⟩)
  by_cases hcov : c.covered = true
  · simp [Coverage.line, hcov] at hs
    exact ⟨hcov, s, hs, hst⟩
  · simp [Coverage.line, hcov] at hs

/-- Scenario 4: while any erase's line is owed the manifest stays unsettled, and every section over it refuses. -/
theorem cold_settlement_waits_for_every_line {cs : List Coverage} {c : Coverage} (hc : c ∈ cs)
    (h : c.line = none) : coldSettle cs = none := by
  cases hs : coldSettle cs with
  | none => rfl
  | some t =>
    obtain ⟨s, hs', _⟩ := recordAt_bounds _ t hs c.line (List.mem_map.mpr ⟨c, hc, rfl⟩)
    rw [h] at hs'
    cases hs'

/-- On every schedule of evidence, a written settlement rests only on covering audits and is dated after each. -/
theorem cold_settlement_rests_on_covered_audits (n : Nat) (es : List (Nat × Verdict Coverage))
    {r : Record Unit Coverage} (h : (Writer.run coldSpec (Writer.start () n) es).record = some r) :
    ∀ c ∈ r.proofs, coldSpec.proves c = true ∧ coldSpec.time c ≤ r.at_ :=
  fun c hc => Writer.never_dated_before_a_proof coldSpec () n es h c hc

/-- `judge_successor` (`fold-core/src/publish_rule.rs`, asked by `TableCat::decide_files`) for a settlement: it applies iff the predecessor lags the table's latest erase and
    the settlement is through exactly that erase. -/
def settlementApplies (settled through lastErase : Nat) : Bool :=
  decide (settled < lastErase) && decide (through = lastErase)

/-- An applied settlement raises the manifest's settlement to the latest erase: monotone, and it leaves no lag. -/
theorem settlement_applies_only_at_the_latest_erase {settled through lastErase : Nat}
    (h : settlementApplies settled through lastErase = true) : settled < through ∧ through = lastErase := by
  simp [settlementApplies] at h
  obtain ⟨h1, h2⟩ := h
  subst h2
  exact ⟨h1, rfl⟩

/-! ## Controls: each hypothesis is needed -/

namespace Control

/-- 09's hardest history: claim A ends at 6, claim B at 9; two members hold A, one holds B. -/
def hardest : List Stamp := [⟨false, 6, true⟩, ⟨false, 6, true⟩, ⟨false, 9, true⟩]

/-- Phase 17's judgement: a quorum through the earliest retained claim alone. -/
def earliestClaimOnly (quorum claimLast : Nat) (r : List Stamp) : Bool := decide (quorum ≤ heldBy claimLast r)

/-- The earliest claim's quorum would resume a writer whose later claim a minority holds; the frontier
    judgement does not. -/
theorem earliestClaimOnly_resumes_on_a_minority_tail :
    earliestClaimOnly 2 6 hardest = true ∧ heldBy 9 hardest < 2 ∧ resumes 2 9 hardest = false := by
  decide

/-- Counting a member that answered fenced would resume where the frontier judgement does not (D9.4). -/
def countsFenced (quorum frontier : Nat) (r : List Stamp) : Bool :=
  decide (quorum ≤ (r.filter fun m => m.onChain && m.accepted == frontier).length)

def withFence : List Stamp := [⟨true, 9, true⟩, ⟨false, 9, true⟩, ⟨false, 6, true⟩]

theorem countsFenced_resumes_past_a_fence :
    countsFenced 2 9 withFence = true ∧ resumes 2 9 withFence = false := by
  decide

/-- A seat that admits on `Resumed` without re-checking its authority (D9.3). -/
def trustsResumed (s : State) : Answer → State
  | .resumed _ => { s with claim := .decided .admitted }
  | a => step 2 s a

theorem trustsResumed_admits_for_a_displaced_seat :
    (trustsResumed start (.resumed false)).claim = .decided .admitted ∧
      (step 2 start (.resumed false)).claim = .pending ∧ (step 2 start (.resumed false)).route = .displaced := by
  decide

/-- The mutant that acknowledges while the recovery waits (D10). -/
def acknowledgeWhileWaiting (s : State) : Bool := decide (s.claim = .decided .admitted) || s.deadline.isSome

theorem acknowledgeWhileWaiting_loses_an_acknowledgement :
    (run 2 start [.undecided 0 0]).Waits ∧
      acknowledgeWhileWaiting (run 2 start [.undecided 0 0]) = true ∧
      acknowledge (run 2 start [.undecided 0 0]) = false := by
  decide

/-- A host timer instead of witnessed time: a host clock that ran `hostElapsed` past the round fences while
    keeper-witnessed time has not advanced at all. -/
def hostTimer (wait hostElapsed : Nat) (s : State) : State :=
  if wait ≤ hostElapsed then { s with route := .fencing } else s

theorem hostTimer_fences_before_the_deadline :
    (hostTimer 2 3 start).route = .fencing ∧ (onUndecided 2 start 0 0).route = .waiting := by
  decide

/-- Without the top, a declared loss would retract the admission: a recovery that keeps reading `decided admitted`
    after a loss whose restart image ends before the claim (frontier 4, claim `[5, 7]`) withdraws a correct seat. -/
theorem flat_order_withdraws_after_a_loss :
    endAgrees (.decided .admitted) none false 5 7 4 = false ∧ endAgrees .revoked none false 5 7 4 = true := by
  decide

/-- Without the frontier, the top checks nothing: a recovery that accepts every end once revoked accepts an end
    before the claim's last position although the restart image holds the whole claim (`covered`). -/
def revokedAlwaysAgrees (v : Verdict Append.Decision) (through : Option Nat) (covered : Bool) (at_ last end_ : Nat) :
    Bool :=
  match v with
  | .revoked => true
  | _ => endAgrees v through covered at_ last end_

theorem revokedAlwaysAgrees_accepts_a_short_end :
    revokedAlwaysAgrees .revoked none true 5 7 6 = true ∧ endAgrees .revoked none true 5 7 6 = false := by
  decide

/-- Without quorum intersection the live admission is retracted (`Append.control_incoherent_cut_retracts`): an
    installed cut ending before the claim excludes what a quorum held. -/
theorem incoherent_cut_retracts_the_live_admission :
    let cut : Append.Evidence := .installed .beforeAt
    liveFacts.le cut ∧ Append.Coherent liveFacts cut = false ∧ Append.settle cut = .excluded := by
  decide

/-- The old disposing-child hold released on absence alone (b1eaf9dff8): it releases over a prepared, unsettled
    disposal, which the waiting record does not. -/
def absenceAlone : Disposal → Bool
  | .settled _ | .gone _ | .absentPrepared _ => true

theorem absenceAlone_releases_a_prepared_disposal :
    absenceAlone (.absentPrepared 3) = true ∧ holdSpec.ready [.decided (.absentPrepared 3)] = none := by
  decide

/-- The recovered end raises one incident when a declared loss revokes its line after it was written, and keeps the
    record: never a retraction (`Writer.incident_once`, `Writer.record_stable`). -/
theorem recovered_end_revoked_raises_one_incident :
    let w := Writer.run (endSpec 5 7) (Writer.start () 1) [(0, .decided ⟨7, .decided .admitted, none, false, 3⟩)]
    let w' := w.step (endSpec 5 7) 0 .revoked
    w.record.isSome = true ∧ w'.record = w.record ∧ w'.incidents = [0] ∧
      (w'.step (endSpec 5 7) 0 .revoked).incidents = [0] := by
  decide

/-- Without the coverage check, an audit that never covered the settling database settles its manifest. -/
def settledOnly (cs : List Coverage) : Option Nat := recordAt (cs.map Coverage.settled)

theorem settledOnly_settles_an_uncovered_manifest :
    settledOnly [⟨some 5, false⟩] = some 5 ∧ coldSettle [⟨some 5, false⟩] = none := by
  decide

/-- Written at the first proved line, a settlement lands while a later erase's audit is still owed. -/
def firstProved (cs : List Coverage) : Option Nat := (cs.map Coverage.line).findSome? id

theorem firstProved_settles_while_a_line_is_owed :
    firstProved [⟨some 3, true⟩, ⟨none, true⟩] = some 3 ∧ coldSettle [⟨some 3, true⟩, ⟨none, true⟩] = none := by
  decide

/-- Applied through a superseded erase, a settlement leaves the manifest lagging the table's latest erase, so its
    sections never plan. -/
def staleApplies (settled through _lastErase : Nat) : Bool := decide (settled < through)

theorem staleApplies_leaves_a_lag :
    staleApplies 1 3 5 = true ∧ settlementApplies 1 3 5 = false := by
  decide

end Control

end RTDB.Log.Settle
