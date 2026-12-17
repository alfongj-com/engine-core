--------------------- MODULE WorkerGenerationObservations ------------------
EXTENDS WorkerGeneration, TLC
Emit == IF Read THEN PrintT(<<s.actor, s.label, IF s'.take THEN 1 ELSE 0>>) ELSE TRUE
Capture == [][Emit]_vars
============================================================================
