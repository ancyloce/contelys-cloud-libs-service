---------------------------------- MODULE MC ----------------------------------
(* The instance that check.sh checks: two events about key "a", one about "b", *)
(* two relays and two consumers.                                               *)
EXTENDS Delivery, TLC

MCTxs == {"a1", "a2", "b1"}
MCKeyOf == "a1" :> "a" @@ "a2" :> "a" @@ "b1" :> "b"

\* The two relays are alike, and so are the two consumers.
MCSymmetry == Permutations(Relays) \cup Permutations(Consumers)
================================================================================
