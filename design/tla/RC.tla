---------------------------- MODULE RC ----------------------------
EXTENDS Reconciler
RCServers == {"s1", "s2", "s3"}
RCRanges == {"r1", "r2"}
RCInit == [r \in RCRanges |-> IF r = "r1" THEN {"s1", "s2"} ELSE {"s2", "s3"}]
RCSpare == {}
RCWeight == [r \in RCRanges |-> 1]
=========================================================================
