---------------------------- MODULE PB ----------------------------
EXTENDS PartitionBudget
PBServers == {"s1", "s2", "s3"}
PBRepair == {"r1"}
PBOrdinary == {"o1", "o2"}
PBInit == [p \in PBRepair \cup PBOrdinary |-> IF p = "o2" THEN "s2" ELSE "s1"]
\* A reachability witness, not a property: a configuration that lists it as an invariant is expected to fail.
NoOrdinaryMoves == \A p \in Ordinary : ~Moving(p)
=========================================================================
