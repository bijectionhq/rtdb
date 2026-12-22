import Logkeeper.Ideal.Successor
import Logkeeper.RecoveredPrefix
import RTDB.System.Multi.AuthenticatedHistory
import RTDB.System.Multi.PriorWriter

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredA

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.RecoveredPrefix
open RTDB.System.Multi.HistoryA
open RTDB.System.Multi.PriorWriter (fenced reached)

noncomputable section

variable {R : Type} (row : Nat → R)

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Use the untrimmed observation clock. In particular the last report
is at 29, not 32 as on the trim branch. The two syncs precede it. -/
theorem receipts :
    let line := continuedLine row (row 0)
    (line.prefixAt 29).sync ⟨1, 6, (batch6 row).chain⟩ 1 = some 25 ∧
    (line.prefixAt 29).sync ⟨1, 6, (batch6 row).chain⟩ 2 = some 28 ∧
    (continued row (row 0) 29).facts = [fact3, fact1] ∧
    (fenced row).facts = [retainedFact, fact3, fact1] ∧
    (fenced row).facts.map Fact.pos = (packets row).map BatchSeal.last := by
  obtain ⟨a, b, before, after, _⟩ := continued_report row (row 0)
  rw [continued_six] at after
  exact ⟨a, b, before, after, rfl⟩

/-- The selected end is unique even for another valid voter choice
at this state. A fact alone would give only the lower bound. -/
theorem cut {F : Nat → Bool} {n : Nat} (cert : Cert (fenced row) 1 F n) : n = 6 := by
  have recorded : retainedFact ∈ (fenced row).facts := by
    rw [(receipts row).2.2.2.1]
    exact List.mem_cons_self
  exact end_eq inj (reached row) recorded (Nat.le_refl 6) cert

/-- The symbolic seals of the original sends are checked on the retained
branch itself. No use of the trimmed branch's later writer fact. -/
theorem partition :
    PacketRun HistoryA.hash [] ((fenced row).log 1) 0 6 (packets row) :=
  (RTDB.System.Multi.PriorWriter.packets row).2.2

/-- Reuse the actual opening walks at the post-fence state. The fence
does not change the writer evidence, chain, or loss table. -/
def retained : Log.Logkeeper.VerifiedPage HistoryA.hash [] (fenced row) where
  checkpoint := (birthPage row).checkpoint
  verified := (birthPage row).verified
  after := (birthPage row).after
  records := (birthPage row).records
  available := (birthPage row).available
  proofAt := (birthPage row).proofAt
  kept := fun _ _ => trivial

private theorem readAt (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] (fenced row))
    (birth : page.after = 0) (i : Nat) (inside : i < page.records.length) :
    page.records[i] = (fenced row).log 1 (i + 1) := by
  have actual := (Log.Logkeeper.page_record_committed inj (reached row) page i inside).1
  rw [birth, Nat.zero_add] at actual
  exact actual.symm

/-- The decoder takes only the cut, original spans and returned records.
Any verified birth read covering the cut gives the same ordered list,
even if it came with a different proof walk. -/
theorem unique {F : Nat → Bool} {n : Nat} (cert : Cert (fenced row) 1 F n)
    (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] (fenced row))
    (birth : page.after = 0) (covered : n ≤ page.records.length) :
    select n (packets row) page.records = some (birthPage row).records := by
  have endAt := cut row cert
  subst n
  rw [selected (partition row) page.records covered]
  apply congrArg some
  change page.records.take 6 = (retained row).records
  refine List.ext_getElem (by rw [List.length_take, Nat.min_eq_left covered] <;> rfl) ?_
  intro i left right
  rw [List.getElem_take]
  have inside : i < page.records.length := by
    rw [List.length_take, Nat.min_eq_left covered] at left
    exact Nat.lt_of_lt_of_le left covered
  exact (readAt row page birth i inside).trans
    (readAt row (retained row) rfl i right).symm

theorem recoverSix :
    select 6 (packets row) (birthPage row).records = some (birthPage row).records ∧
    PacketRun HistoryA.hash [] ((fenced row).log 1) 0 6 (packets row) ∧
    Cert (fenced row) 1 votes 6 ∧ Replicated (fenced row) 1 6 :=
  ⟨unique row (RTDB.System.Multi.PriorWriter.cert row) (retained row) rfl (Nat.le_refl 6),
    partition row, RTDB.System.Multi.PriorWriter.cert row, RTDB.System.Multi.PriorWriter.replicated row⟩

theorem member {p : Nat} (lo : 0 < p) (hi : p ≤ 6) :
    ∃ b, PacketRun.Holds (packets row) p b ∧
      (∀ c, PacketRun.Holds (packets row) p c → b = c) ∧
      b.plainRoot[p - b.previousLast - 1]? = (birthPage row).records[p - 1]? ∧
      SegmentOpenable (fenced row) 1 p := by
  obtain ⟨b, held, only⟩ := (recoverSix row).2.1.cover lo hi
  refine ⟨b, held, only, ?_, birth_open row lo hi⟩
  have inside : p - 1 < (retained row).records.length := by change p - 1 < 6; omega
  change b.plainRoot[p - b.previousLast - 1]? = (retained row).records[p - 1]?
  rw [List.getElem?_eq_getElem inside, readAt row (retained row) rfl,
    show p - 1 + 1 = p by omega]
  have same : (states row 15).log 1 p = (fenced row).log 1 p := by
    have choices : p = 1 ∨ p = 2 ∨ p = 3 ∨ p = 4 ∨ p = 5 ∨ p = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  exact (packet_record row held).trans (congrArg some same)

/-- Use the fence and copy observations as the seal guards. The transmitted
page is read at the fence. Later history is used only for agreement,
so later retention need not leave this page physically readable. -/
theorem inherited (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] (fenced row))
    (birth : page.after = 0) (covered : 6 ≤ page.records.length)
    {t : Sys Nat Nat R Nat}
    (later : Steps HistoryA.hash []
      (Successor.installed (fenced row) 1 2 6 58 2 2 votes) t) :
    PacketRun HistoryA.hash [] (history t) 0 6 (packets row) ∧
    ∃ out, select 6 (packets row) page.records = some out ∧
      out = (birthPage row).records ∧ out.length = 6 ∧
      ∀ i, i < 6 → out[i]? = some (history t (i + 1)) ∧
        ∃ b, PacketRun.Holds (packets row) (i + 1) b ∧
          ∀ c, PacketRun.Holds (packets row) (i + 1) c → b = c := by
  obtain ⟨_, run, cert, copies⟩ := recoverSix row
  have installed := Successor.inherited (T := 2) 58 2 2 inj (reached row)
    rfl cert copies rfl rfl (show 2 ∉ ([1] : List Nat) by decide) run
  have same := (installed.2.2.2.2.2 t later).1
  have carried := transport run same.symm
  have read : ∀ i, i < 6 → page.records[i]? = some (history t (i + 1)) := by
    intro i hi
    have inside := Nat.lt_of_lt_of_le hi covered
    rw [List.getElem?_eq_getElem inside, readAt row page birth i inside,
      same (i + 1) (Nat.succ_pos i) hi]
  obtain ⟨out, selectedRows, size, positions⟩ := ordered carried covered read
  have eq := Option.some.inj (selectedRows.symm.trans (unique row cert page birth covered))
  exact ⟨carried, out, selectedRows, eq, size, positions⟩

/-- Missing the final member cannot authorize a shorter end inside
the packet, even when the first five rows all verify individually. -/
theorem interrupted (extra : List R) :
    select 6 (packets row) ((birthPage row).records.take 5) = none ∧
    select 5 (packets row) (birthPage row).records = none ∧
    select 6 (packets row) ((birthPage row).records ++ extra) = some (birthPage row).records :=
  ⟨torn (show 5 < 6 by decide), rfl, rfl⟩

private theorem fence23 {s : Sys Nat Nat R Nat}
    (reach : Reachable HistoryA.hash [] s) (gen : s.gen 1 = some genesis)
    (two : s.Present 2 1) (three : s.Present 3 1)
    (a : s.aacc 2 1 = 6) (b : s.aacc 3 1 = 3) (held : s.acc 2 1 = 6) :
    ∃ t : Sys Nat Nat R Nat, Reachable HistoryA.hash [] t ∧ Cert t 1 survivors 6 ∧
      t.log = s.log ∧ t.acc = s.acc ∧ t.aacc = s.aacc ∧ t.facts = s.facts := by
  have first := reach.step (Step.fence _ 2 1 genesis gen (by decide) two)
  have both := first.step (Step.fence _ 3 1 genesis gen (by decide) three)
  have majority : Quorum genesis.members survivors := by unfold Quorum; decide
  refine ⟨_, both, ⟨genesis, gen, majority, ?_, 2, by decide, rfl, Nat.le_of_eq held.symm⟩,
    rfl, rfl, rfl, rfl⟩
  intro k _ h
  unfold survivors at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact ⟨rfl, Nat.le_of_eq a⟩
  · exact ⟨rfl, Nat.le_trans (Nat.le_of_eq b) (by decide)⟩

/-- Two other continuations of the very same retained cut. The observer
gets both fence lengths, all six records and even the writer facts.
Keeper one's private acceptance remains unknown. Local clocks and
unreported writer state are deliberately outside this observation. -/
theorem unseen (fresh : R) :
    ∃ a b : Sys Nat Nat R Nat,
      Reachable HistoryA.hash [] a ∧ Reachable HistoryA.hash [] b ∧
      Cert a 1 survivors 6 ∧ Cert b 1 survivors 6 ∧
      a.acc 2 1 = b.acc 2 1 ∧ a.acc 3 1 = b.acc 3 1 ∧
      Agree (a.log 1) (b.log 1) 6 ∧ a.facts = b.facts ∧
      a.aacc 1 1 = 6 ∧ b.aacc 1 1 = 7 ∧ b.log 1 7 = fresh ∧
      ¬ Committed b 1 7 := by
  let line := continuedLine (fun _ => fresh) fresh
  obtain ⟨a, ra, ca, la, sa, aa, fa⟩ := fence23
    (line.prefixAt 30).rooted.syncTrace.reachable rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl
  obtain ⟨b, rb, cb, lb, sb, ab, fb⟩ := fence23
    (line.prefixAt 32).rooted.syncTrace.reachable rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl
  refine ⟨a, b, ra, rb, ca, cb, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [sa, sb] <;> rfl
  · rw [sa, sb] <;> rfl
  · rw [la, lb]
    intro p lo hi
    have choices : p = 1 ∨ p = 2 ∨ p = 3 ∨ p = 4 ∨ p = 5 ∨ p = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  · rw [fa, fb] <;> rfl
  · rw [aa] <;> rfl
  · rw [ab] <;> rfl
  · rw [lb] <;> rfl
  · intro commit
    have bound := _root_.Logkeeper.Ideal.PriorWriter.ceiling cb
      (Steps.refl (H := HistoryA.hash) (d0 := [])) commit
    omega

/-- A missing writer report cannot settle an in-flight packet either:
one more acceptance, still before the report, already makes it effective.
This branch cannot supply the preceding six-end certificate. -/
theorem beforeReport (fresh : R) :
    (continued row fresh 33).facts = (continued row fresh 30).facts ∧
    Committed (continued row fresh 33) 1 7 ∧
    ∀ t, Steps HistoryA.hash [] (continued row fresh 33) t → ∀ F, ¬ Cert t 1 F 6 := by
  have majority : Quorum genesis.members votes := by unfold Quorum; decide
  have effective : Committed (continued row fresh 33) 1 7 := by
    refine ⟨genesis, rfl, votes, majority, ?_⟩
    intro k _ h
    unfold votes at h
    rcases of_decide_eq_true h with rfl | rfl <;> exact Nat.le_refl 7
  refine ⟨rfl, effective, ?_⟩
  intro t run F cert
  have later := run.keeps_commit inj
    ((continuedLine row fresh).prefixAt 33).rooted.syncTrace.reachable effective
  have bound := _root_.Logkeeper.Ideal.PriorWriter.ceiling cert
    (Steps.refl (H := HistoryA.hash) (d0 := [])) later
  omega

end
end RTDB.System.Multi.RecoveredA
