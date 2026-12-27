import RTDB.Link.Generated
import RTDB.Due.Report

/-! `attachment/src/due/report_step.rs` `applied`, the contract of `report_step` in Verus area `due_report`, is Lean
`RTDB.Due.Report.step`, and `Report.applyReport_step` gives `applyReport` from it. `attachment/src/due/first_step.rs` `first`,
which `fires_no_later` selects, is `Report.minOpt`. -/

namespace RTDB.Link.due_report

open RTDB.Due

def sealOf : Report.Stage → Option Nat
  | .cover => none
  | .sealed lsn => some lsn

def stepOf : Report.Step → ReportStep
  | .keep => .Keep
  | .join => .Join
  | .replace => .Replace

theorem gt_iff (p q : Report.Position) : p.cmp q = .gt ↔ q.cmp p = .lt := by
  obtain ⟨v, s⟩ := p
  obtain ⟨w, t⟩ := q
  by_cases lower : v < w
  · have back : ¬ w < v := by omega
    simp [Report.Position.cmp, lower, back]
  · by_cases higher : w < v
    · simp [Report.Position.cmp, lower, higher]
    · have same : v = w := by omega
      subst same
      cases s with
      | cover => cases t <;> simp [Report.Position.cmp, Report.Stage.cmp]
      | sealed a =>
        cases t with
        | cover => simp [Report.Position.cmp, Report.Stage.cmp]
        | sealed b =>
          by_cases first : a < b
          · have back : ¬ b < a := by omega
            simp [Report.Position.cmp, Report.Stage.cmp, first, back]
          · by_cases second : b < a <;> simp [Report.Position.cmp, Report.Stage.cmp, first, second]

theorem link_applied (held incoming : Report.Position) :
    applied held.version (sealOf held.stage) incoming.version (sealOf incoming.stage) =
      stepOf (Report.step held incoming) := by
  have below_iff : ∀ p q : Report.Position,
      below p.version (sealOf p.stage) q.version (sealOf q.stage) ↔ p.cmp q = .lt := by
    intro p q
    obtain ⟨v, s⟩ := p
    obtain ⟨w, t⟩ := q
    by_cases lower : v < w
    · simp [below, Report.Position.cmp, lower]
    · by_cases higher : w < v
      · have other : ¬ v = w := by omega
        simp [below, Report.Position.cmp, lower, higher, other]
      · have same : v = w := by omega
        subst same
        cases s with
        | cover => cases t <;> simp [below, Report.Position.cmp, Report.Stage.cmp, sealOf]
        | sealed a =>
          cases t with
          | cover => simp [below, Report.Position.cmp, Report.Stage.cmp, sealOf]
          | sealed b =>
            by_cases first : a < b
            · simp [below, Report.Position.cmp, Report.Stage.cmp, sealOf, first]
            · by_cases second : b < a <;>
                simp [below, Report.Position.cmp, Report.Stage.cmp, sealOf, first, second]
  unfold applied Report.step
  have less := below_iff incoming held
  have more := (below_iff held incoming).trans (gt_iff incoming held).symm
  simp only [less, more]
  cases order : incoming.cmp held <;> cases h : held.stage <;> cases i : incoming.stage <;>
    simp [sealOf, Report.Stage.isCover, stepOf]

theorem link_no_later (a b : Option Int) : no_later a b ↔ Report.keepsLeft a b := by
  cases a with
  | none => cases b <;> simp [no_later, Report.keepsLeft, Report.minOpt]
  | some x =>
    cases b with
    | none => simp [no_later, Report.keepsLeft, Report.minOpt]
    | some y =>
      by_cases earlier : x ≤ y
      · simp [no_later, Report.keepsLeft, Report.minOpt, earlier]
      · have different : y ≠ x := by omega
        simp [no_later, Report.keepsLeft, Report.minOpt, earlier, different]

theorem link_write_join (unchanged : Bool) : write_join unchanged ↔ Report.writeJoin unchanged := by
  cases unchanged <;> simp [write_join, Report.writeJoin]

theorem link_loses_key (retained : Bool) : loses_key retained ↔ Report.losesKey retained := by
  cases retained <;> simp [loses_key, Report.losesKey]

#print axioms link_no_later
#print axioms link_write_join
#print axioms link_loses_key
#print axioms Report.equal_instants_keep_the_stored_payload
#print axioms Report.skipping_an_unchanged_join_preserves_the_report
#print axioms Report.only_removed_keys_end_on_replacement

theorem link_first (a b : Option Int) : first a b = Report.minOpt a b := by
  cases a with
  | none => cases b <;> simp [first, no_later, Report.minOpt]
  | some at_ =>
    cases b with
    | none => simp [first, no_later, Report.minOpt]
    | some other => by_cases sooner : at_ ≤ other <;> simp [first, no_later, Report.minOpt, sooner]

#print axioms link_applied
#print axioms link_first

def invitationOf : Invited → Report.Invitation
  | .Never => .never
  | .Unanswered => .unanswered
  | .At due => .armed due

theorem link_covered_arm_spec (invited : Invited) (known : Bool) (now : Int) :
    covered_arm_spec invited known now ↔ Report.armCovered (invitationOf invited) known now := by
  cases invited <;> cases known <;> simp [covered_arm_spec, Report.armCovered, invitationOf]

theorem link_after_fire_spec (againAt : Option Int) :
    invitationOf (after_fire_spec againAt) = Report.afterFire againAt := by
  cases againAt <;> rfl

#print axioms link_covered_arm_spec
#print axioms link_after_fire_spec
#print axioms Report.a_fire_covers_an_inflight_append
#print axioms Report.an_unanswered_arm_stays_with_the_seat

end RTDB.Link.due_report
