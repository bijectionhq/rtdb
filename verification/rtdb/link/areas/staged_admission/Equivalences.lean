import RTDB.Link.Generated
import RTDB.Query.StagedAdmission

namespace RTDB.Link.staged_admission

open RTDB.Query

theorem link_accepts_edit_spec (prior : Option Bool) (adding : Bool) :
    accepts_edit_spec prior adding ↔ StagedAdmission.mayFollow prior adding := by
  cases prior with
  | none => simp [accepts_edit_spec, StagedAdmission.mayFollow]
  | some before => cases before <;> cases adding <;> simp [accepts_edit_spec, StagedAdmission.mayFollow]

theorem link_edits_fit_spec (added removed limit : Nat) :
    edits_fit_spec added removed limit ↔ StagedAdmission.editBudget added removed limit := by
  rfl

theorem link_charge_bytes_spec (prior : Option Nat) (more cap : Nat) :
    charge_bytes_spec prior more cap = StagedAdmission.nextBytes prior more cap := by
  cases prior <;> rfl

theorem byte_fields_compose (prior : Option Nat) (left right cap : Nat) :
    charge_bytes_spec (charge_bytes_spec prior left cap) right cap =
      charge_bytes_spec prior (left + right) cap := by
  simp only [link_charge_bytes_spec, StagedAdmission.charge_in_parts]

theorem link_storage_fits_spec (instant : Bool) (rows series limit : Nat) :
    storage_fits_spec instant rows series limit ↔ StagedAdmission.storage instant rows series limit := by
  cases instant <;> simp [storage_fits_spec, StagedAdmission.storage] <;> omega

theorem link_sample_fits_spec (expires accepted absolute relative : Bool) :
    sample_fits_spec expires accepted absolute relative ↔ StagedAdmission.lifetime expires accepted absolute relative := by
  cases expires <;> cases accepted <;> cases absolute <;> cases relative <;>
    simp [sample_fits_spec, StagedAdmission.lifetime]

def issueOf : EditIssue → StagedAdmission.EditIssue
  | .Address => .address
  | .Payload => .payload

theorem link_edit_issue_spec (address selected : Bool) (payload : Option Bool) :
    (edit_issue_spec address selected payload).map issueOf = StagedAdmission.editIssue address selected payload := by
  cases payload with
  | none => cases address <;> cases selected <;> simp [edit_issue_spec, issueOf, StagedAdmission.editIssue]
  | some ok => cases address <;> cases selected <;> cases ok <;>
      simp [edit_issue_spec, issueOf, StagedAdmission.editIssue]

#print axioms link_edit_issue_spec
#print axioms link_accepts_edit_spec
#print axioms link_edits_fit_spec
#print axioms link_charge_bytes_spec
#print axioms byte_fields_compose
#print axioms link_storage_fits_spec
#print axioms link_sample_fits_spec

end RTDB.Link.staged_admission
