namespace RTDB.Recovery.Framing

def boundedFieldEnd (available body length : Nat) : Option Nat :=
  if body + length ≤ available then some (body + length) else none

end RTDB.Recovery.Framing
