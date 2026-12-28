import RTDB.Log.Contract
import Logkeeper.Ideal.PriorWriter
import RTDB.System.Multi.HistoryA

set_option autoImplicit false

namespace RTDB.System.Multi.PriorWriter

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition
open HistoryA (genesis votes untrimmed untrimmedLine continued continuedLine)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type}

private abbrev State (R : Type) := Sys Nat Nat R Nat

/-- Only the response table, invocation, fence bits and step index change.
Keep the actual operation sync map and tenure across these five events. -/
private structure Round {s : State R} (start : Log.Logkeeper.Prefix HistoryA.hash [] id s) where
  last : State R
  tenure : WriterFaithfulTenure last
  path : HistoryRunSteps HistoryA.hash [] s start.tenure start.sync last tenure start.sync

variable {s : State R} {start : Log.Logkeeper.Prefix HistoryA.hash [] id s}

private def advance (x : Round start) {t : State R}
    (step : Step HistoryA.hash [] x.last t)
    (installed : t.installed = x.last.installed) (accepted : t.aacc = x.last.aacc)
    (gen : t.gen = x.last.gen) (len : t.wlen = x.last.wlen) (log : t.log = x.last.log)
    (tick : t.now = x.last.now + 1) (facts : t.facts = x.last.facts) : Round start :=
  let reach := (start.rooted.extend x.path).syncTrace.reachable
  ⟨t, x.tenure.extendQuiet HistoryA.inj reach step installed,
    x.path.tail (.other HistoryA.inj reach step installed
      (fun _ _ _ => by rw [accepted]) (fun _ _ h => by rw [gen]; exact h)
      (fun _ _ h e => by rw [gen, h] at e; cases e)
      (fun _ _ => by rw [len]; exact Nat.le_refl _) (fun _ _ _ _ => by rw [log]) tick
      (fun _ h => .inl (by rw [facts] at h; exact h)))⟩

private def collect (a : Log.Logkeeper.Prefix HistoryA.hash [] id s)
    (fresh : s.inv 1 = none) (header : s.gen 1 = some genesis)
    (one : s.Present 1 1) (two : s.Present 2 1) : Round a :=
  let x : Round a := ⟨s, a.tenure, .refl _ _⟩
  let i := advance x (.invoke _ 1 fresh) rfl rfl rfl rfl rfl rfl rfl
  let j := advance i (.fence _ 1 1 genesis header (by decide) one) rfl rfl rfl rfl rfl rfl rfl
  let k := advance j (.fence _ 2 1 genesis header (by decide) two) rfl rfl rfl rfl rfl rfl rfl
  let u := advance k (.respond _ 1 1 1 genesis s.now rfl header (by decide) one)
    rfl rfl rfl rfl rfl rfl rfl
  advance u (.respond _ 1 2 1 genesis s.now rfl header (by decide) two)
    rfl rfl rfl rfl rfl rfl rfl

variable (row : Nat → R)

private def roundSix := collect ((untrimmedLine row).prefixAt 15) rfl rfl ⟨rfl, rfl⟩ ⟨rfl, rfl⟩

def fenced : Sys Nat Nat R Nat := (roundSix row).last

def fencedPrefix : Log.Logkeeper.Prefix HistoryA.hash [] id (fenced row) :=
  ⟨(roundSix row).tenure, ((untrimmedLine row).prefixAt 15).sync,
    ((untrimmedLine row).prefixAt 15).rooted.extend (roundSix row).path⟩

/-- The wake at step four is still the only installed opener.
The fence itself allocates neither a writer epoch nor a log position. -/
def wf : WriterFaithfulTenure (fenced row) := (fencedPrefix row).tenure

theorem writerKey : (wf row).writerKey = id := rfl

theorem strict : ∀ i t, (fenced row).installed i = some t → (wf row).epochOf i < 2 := by
  intro i t installed
  change upd (fun _ => none) 1 (some 4) i = some t at installed
  by_cases same : i = 1
  · subst i
    exact Nat.lt_succ_self 1
  · simp [upd, same] at installed

theorem history_steps :
    ((untrimmedLine row).prefixAt 15).Extends (fencedPrefix row) := (roundSix row).path

theorem fence_steps : Steps HistoryA.hash [] (untrimmed row 15) (fenced row) :=
  (roundSix row).path.steps

theorem reached : Reachable HistoryA.hash [] (fenced row) :=
  (fencedPrefix row).rooted.syncTrace.reachable

/-- The untrimmed run commits at 29, three transitions earlier than fact6.
The third member has caught up only through the second packet. -/
theorem packets :
    (fenced row).facts = [HistoryA.retainedFact, HistoryA.fact3, HistoryA.fact1] ∧
    (fenced row).acc 3 1 = 3 ∧
    PacketRun HistoryA.hash [] ((fenced row).log 1) 0 6
      [HistoryA.batch6 row, HistoryA.batch3 row, HistoryA.batch1 row] :=
  ⟨rfl, rfl, .append (HistoryA.batch6 row) (HistoryA.prior6 row) (show 3 < 6 by decide) rfl rfl⟩

theorem ack : Acked (fenced row) 1 6 :=
  ⟨29, HistoryA.retainedFact, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

private theorem majority : Quorum genesis.members votes := by unfold Quorum; decide

private theorem guards :
    Cert (fenced row) 1 votes 6 ∧ Replicated (fenced row) 1 6 := by
  have result := _root_.Logkeeper.Ideal.PriorWriter.at_tip (q := 1) (g := genesis)
    HistoryA.inj (reached row) rfl (ack row) rfl majority
    (fun _ => ⟨1, 6, 3, true⟩) (by
      intro k _ h
      unfold votes at h
      rcases of_decide_eq_true h with rfl | rfl <;> exact ⟨rfl, rfl, rfl⟩)
  refine ⟨result.1, result.2 (majority.mono ?_)⟩
  intro k _ h
  unfold votes at h
  rcases of_decide_eq_true h with rfl | rfl <;> rfl

theorem cert : Cert (fenced row) 1 votes 6 := (guards row).1

theorem replicated : Replicated (fenced row) 1 6 := (guards row).2

theorem upper {row : Nat → R} {t : Sys Nat Nat R Nat} {p : Nat}
    (run : Steps HistoryA.hash [] (fenced row) t) (commit : Committed t 1 p) : p ≤ 6 :=
  _root_.Logkeeper.Ideal.PriorWriter.ceiling (cert row) run commit

theorem unique_end {F : Nat → Bool} {E : Nat} (other : Cert (fenced row) 1 F E) : E = 6 := by
  obtain ⟨lo, hi⟩ := _root_.Logkeeper.Ideal.PriorWriter.interval HistoryA.inj
    (reached row) (ack row) other
  exact Nat.le_antisymm hi lo

/-- The quorum underlying the retained writer fact remains a witness.
This concerns historical append admission, even after a wipe. -/
theorem effective_iff {t : Sys Nat Nat R Nat} {p : Nat}
    (run : Steps HistoryA.hash [] (fenced row) t) : Committed t 1 p ↔ p ≤ 6 := by
  refine ⟨upper run, fun hi => ?_⟩
  have fact : HistoryA.retainedFact ∈ (fenced row).facts := List.mem_cons_self
  have six : Committed (fenced row) 1 6 :=
    (reachable_inv HistoryA.inj (reached row)).fact_committed fact
  obtain ⟨g, gen, A, votesAtSix, admitted⟩ := run.keeps_commit HistoryA.inj (reached row) six
  exact ⟨g, gen, A, votesAtSix, fun k hk yes => Nat.le_trans hi (admitted k hk yes)⟩

/-- The budget is evaluated at the later cut. A surviving majority
excludes declared loss and preserves *all* six positions in history.
Opening the bytes after trim still needs separate evidence. -/
theorem kept {t : Sys Nat Nat R Nat} (run : Steps HistoryA.hash [] (fenced row) t)
    (budget : Quorum genesis.members (fun k => !t.gone k 1)) :
    Agree (history t) ((fenced row).log 1) 6 := by
  have gen : (fenced row).gen 1 = some genesis := rfl
  have safe : t.lost 1 = none := by
    apply unlost_of_wipe_budget (run.reachable (reached row))
    intro other eq
    rw [run.keeps_genesis gen] at eq
    cases eq
    exact budget
  intro p lo hi
  have admitted := (effective_iff row (t := fenced row) (p := p) .refl).mpr hi
  exact effective_is_history HistoryA.inj (reached row) (time := 4) rfl admitted lo run safe

private theorem others : Quorum genesis.members HistoryA.survivors := by unfold Quorum; decide

/-- Even two positive replies fail if one belongs to another segment.
This is a rejection rule on candidate tables, with no assumption that
the foreign snapshot is a legal step of the old segment. -/
theorem mixed_generation {t : Sys Nat Nat R Nat} {q : Nat} {sn : Snap}
    (reply : t.resp q 2 = some sn) (different : sn.seg ≠ 1)
    (silent : t.resp q 3 = none) :
    ¬ Quorum genesis.members (holdsThrough t q 1 0) := by
  intro qv
  obtain ⟨k, _, yes, hk⟩ := quorum_intersect qv others
  unfold HistoryA.survivors at hk
  rcases of_decide_eq_true hk with rfl | rfl
  · simp [holdsThrough, reply, different] at yes
  · simp [holdsThrough, silent] at yes

/-- Substituting another invocation for slot two loses the quorum. -/
theorem mixed :
    Quorum genesis.members (holdsThrough (fenced row) 1 1 6) ∧
    ¬ Quorum genesis.members (fun k => holdsThrough (fenced row) (if k = 2 then 2 else 1) 1 6 k) := by
  refine ⟨majority.mono ?_, ?_⟩
  · intro k _ h
    unfold votes at h
    rcases of_decide_eq_true h with rfl | rfl <;> rfl
  · intro q
    obtain ⟨k, _, yes, hk⟩ := quorum_intersect q others
    unfold HistoryA.survivors at hk
    rcases of_decide_eq_true hk with rfl | rfl <;> exact absurd yes (show false ≠ true by decide)

/-- Old replies remain real after both voters lose their slots.
They cannot show availability in a fresh round, even at position zero. -/
theorem stale :
    ∃ b : Sys Nat Nat R Nat, Steps HistoryA.hash [] (fenced row) b ∧
      Quorum genesis.members (holdsThrough b 1 1 6) ∧
      ∀ t, Steps HistoryA.hash [] b t → ¬ Quorum genesis.members (holdsThrough t 2 1 0) := by
  have first := Step.wipe (H := HistoryA.hash) (d0 := []) (fenced row) 1 1 genesis rfl
  have path := (Steps.tail .refl first).tail (Step.wipe _ 2 1 genesis rfl)
  refine ⟨_, path, (mixed row).1, ?_⟩
  intro t run
  refine unavailable_round HistoryA.inj (path.reachable (reached row)) ?_ rfl run 0
  intro q
  obtain ⟨k, _, live, hk⟩ := quorum_intersect q majority
  unfold votes at hk
  rcases of_decide_eq_true hk with rfl | rfl <;> exact absurd live (show false ≠ true by decide)

variable (fresh : R)

private def oneVote := collect ((continuedLine row fresh).prefixAt 32) rfl rfl ⟨rfl, rfl⟩ ⟨rfl, rfl⟩

/-- Fork after the very same local write and first acceptance.
Fence now and the maximum is seven without a quorum at seven.
Let the outstanding second admission land first and it becomes effective
before the writer fact. Neither route proves delivery to the application. -/
theorem outstanding :
    ∃ b : Sys Nat Nat R Nat,
      Steps HistoryA.hash [] (untrimmed row 15) (continued row fresh 32) ∧
      Steps HistoryA.hash [] (continued row fresh 32) b ∧
      Cert b 1 votes 7 ∧ ¬ Committed b 1 7 ∧ ¬ Acked b 1 7 ∧
      ¬ Quorum genesis.members (holdsThrough b 1 1 7) ∧
      Step HistoryA.hash [] (continued row fresh 32) (continued row fresh 33) ∧
      Committed (continued row fresh 33) 1 7 ∧ ¬ Acked (continued row fresh 33) 1 7 ∧
      Step HistoryA.hash [] (continued row fresh 33) (continued row fresh 34) ∧
      Acked (continued row fresh 34) 1 7 := by
  let b := (oneVote row fresh).last
  have path := (oneVote row fresh).path.steps
  have reach : Reachable HistoryA.hash [] b :=
    path.reachable ((continuedLine row fresh).prefixAt 32).rooted.syncTrace.reachable
  have noFact : ∀ a : State R, a.facts = [HistoryA.retainedFact, HistoryA.fact3, HistoryA.fact1] →
      ¬ Acked a 1 7 := by
    rintro a eq ⟨_, f, hf, _, _, pos, _⟩
    rw [eq] at hf
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hf
    rcases hf with rfl | rfl | rfl <;> cases pos
  refine ⟨b, ((continuedLine row fresh).interval (show 30 ≤ 32 by decide)).steps, path, ?_, ?_,
    noFact b rfl, ?_, (HistoryA.continued_step row fresh (show 32 < 34 by decide)).step,
    ?_, noFact (continued row fresh 33) rfl, (HistoryA.continued_step row fresh (show 33 < 34 by decide)).step,
    33, HistoryA.seventhFact, List.mem_cons_self, rfl, rfl, rfl, rfl⟩
  · let read := fun k : Nat => if k = 1 then Snap.mk 1 7 6 true else Snap.mk 1 6 3 true
    have answers : ∀ k ∈ genesis.members, votes k = true →
        b.resp 1 k = some (read k) ∧ (read k).seg = 1 ∧ (read k).fenced = true := by
      intro k _ h
      unfold votes at h
      rcases of_decide_eq_true h with rfl | rfl <;> exact ⟨rfl, rfl, rfl⟩
    exact (recover_guards (g := genesis) (S := 1) (q := 1) (E := 7) HistoryA.inj reach rfl .refl majority read
      answers (by
        intro k _ h
        unfold votes at h
        rcases of_decide_eq_true h with rfl | rfl
        · exact Nat.le_refl 7
        · exact Nat.le_succ 6)
      ⟨1, by decide, rfl, rfl, Nat.le_refl 7⟩).1
  · rintro ⟨g, hg, A, qa, admitted⟩
    have eq : some genesis = some g := hg
    cases eq
    obtain ⟨k, hk, ak, other⟩ := quorum_intersect qa others
    have high := admitted k hk ak
    unfold HistoryA.survivors at other
    rcases of_decide_eq_true other with rfl | rfl
    · exact absurd high (show ¬ 7 ≤ 6 by decide)
    · exact absurd high (show ¬ 7 ≤ 3 by decide)
  · intro q
    obtain ⟨k, _, yes, hk⟩ := quorum_intersect q others
    unfold HistoryA.survivors at hk
    rcases of_decide_eq_true hk with rfl | rfl <;> exact absurd yes (show false ≠ true by decide)
  · refine ⟨genesis, rfl, votes, majority, ?_⟩
    intro k _ h
    unfold votes at h
    rcases of_decide_eq_true h with rfl | rfl <;> exact Nat.le_refl 7

end
end RTDB.System.Multi.PriorWriter
