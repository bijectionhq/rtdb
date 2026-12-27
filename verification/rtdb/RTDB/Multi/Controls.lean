import RTDB.Multi.Activation

namespace RTDB.Writer.Controls

private def publishWhileOpen (base : Nat) : Bool := decide (base = 4)

theorem publish_without_end :
    Multi.Activation.mayPublish .open 4 = false ∧ publishWhileOpen 4 = true := by decide

end RTDB.Writer.Controls
