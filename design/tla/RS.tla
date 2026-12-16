---------------------------- MODULE RS ----------------------------
EXTENDS Reconciler
RSServers == {"s1", "s2", "s3"}
RSRanges == {"r1", "r2", "r3"}
RSSpare == {"r3"}
RSInit == [r \in RSRanges |-> IF r = "r1" THEN {"s1", "s2"} ELSE IF r = "r2" THEN {"s2", "s3"} ELSE {}]
RSWeight == [r \in RSRanges |-> IF r = "r1" THEN 3 ELSE IF r = "r2" THEN 2 ELSE 0]
=========================================================================
