---------------------------- MODULE PT ----------------------------
EXTENDS Partition
PTServers == {"s1", "s2", "s3"}
PTPartitions == {"p1", "p2"}
PTWorkers == {"w1", "w2"}
PTOwner == [p \in PTPartitions |-> IF p = "p1" THEN "s1" ELSE "s2"]
=========================================================================
