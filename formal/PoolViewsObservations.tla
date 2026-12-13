----------------------- MODULE PoolViewsObservations ------------------------
EXTENDS PoolViews, TLC
\* Changes of sender, network history, lease owner and replacement order
\* are invisible once the rows have been normalized for the status model.
Emit == PrintT(<<s.chain, View(1), View(2)>>)
Capture == []Emit
=============================================================================
