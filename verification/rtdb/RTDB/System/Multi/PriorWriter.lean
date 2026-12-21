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
      (fun _ _ => by rw [len]) (fun _ _ _ _ => by rw [log]) tick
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

end
end RTDB.System.Multi.PriorWriter
