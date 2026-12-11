---------------------------- MODULE MC ----------------------------
EXTENDS DataMove

MCServers == {"s1", "s2", "s3"}
MCMoves == {"m1", "m2", "m3"}
MCInitTeam == {"s1", "s2"}
MCDest == [m \in MCMoves |-> IF m = "m1" THEN {"s2", "s3"} ELSE {"s1", "s3"}]

=========================================================================
