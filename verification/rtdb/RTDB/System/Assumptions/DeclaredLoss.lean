import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Units

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

/-- A predecessor lease requested before closure expires before the drained successor is published. -/
theorem predecessor_lease_precedes_successor
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (predecessor declarer : env.Process) {request closure observed published now : Nat}
    (requestedBeforeClosure : request ≤ closure) (observedAfterClosure : closure ≤ observed)
    (observedBeforePublish : observed ≤ published) (requestBeforeUse : request ≤ now)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) params.servingLease.microseconds)
    (drained : Serve.Lease.drainElapsed (env.monotonicReading declarer observed)
      (env.monotonicReading declarer published) params.servingLease.microseconds params.rateErrorPpm) :
    now < published :=
  Serve.Lease.declared_successor_closes_acks
    (toServingRate params.rateErrorPpm (env.monotonicReading predecessor)
      (fun start finish ordered => (shared.aRate predecessor start finish ordered).2))
    (toServingRate params.rateErrorPpm (env.monotonicReading declarer)
      (fun start finish ordered => (shared.aRate declarer start finish ordered).2))
    requestedBeforeClosure observedAfterClosure observedBeforePublish requestBeforeUse leased drained

end RTDB.System.Assumptions
