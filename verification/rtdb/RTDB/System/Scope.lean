import Init

set_option autoImplicit false

namespace RTDB.System

inductive Mode where
  | multi
  | defaultMode
  deriving DecidableEq

inductive StreamRole where
  | journal
  | rootControl
  | activationControl
  | application
  deriving DecidableEq

inductive IncarnationClause where
  | uniqueBinding
  | supersededSilent
  | exactStart
  | lineageBeforeServing
  | declaredLossSilence
  deriving DecidableEq

inductive IsolationClause where
  | capabilityAdmission
  | tenantRouting
  | tenantObservations
  | labelObservations
  deriving DecidableEq

/-- G21 and G22 are Bijection guarantees and sit outside the system model. -/
inductive RtdbGuarantee where
  | g1 | g2 | g3 | g3Intake | g4 | g5 | g6 | g7 | g8 | g9 | g10
  | g11 | g12 | g13 | g14 | g15
  | g16 (clause : IncarnationClause)
  | g17 | g18
  | g19 (clause : IsolationClause)
  | g20
  deriving DecidableEq

def RtdbGuarantee.inScope : Mode → RtdbGuarantee → Bool
  | .multi, .g3Intake => false
  | .multi, _ => true
  | .defaultMode, .g15 | .defaultMode, .g17 | .defaultMode, .g18 => false
  | .defaultMode, .g16 clause =>
      clause == .uniqueBinding || clause == .supersededSilent
  | .defaultMode, .g19 clause => clause == .labelObservations
  | .defaultMode, _ => true

end RTDB.System
