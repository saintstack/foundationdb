---------------------------- MODULE RG ----------------------------
EXTENDS RegionChange
RGServers == {"s1", "s2", "s3", "s4"}
RGRanges == {"r1", "r2"}
RGInit == [r \in RGRanges |-> IF r = "r1" THEN {"s1"} ELSE {"s2"}]
RGRegion == [s \in RGServers |-> IF s = "s1" \/ s = "s2" THEN 1 ELSE 2]
=========================================================================
