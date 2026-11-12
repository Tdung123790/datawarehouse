# HD-01

Issue:
dropoff_datetime <= pickup_datetime

Decision:
Exclude from Gold models

Reason:
Physically impossible trip sequence

Affected Rows:
917,987

# HD-02

Issue:
Negative fare amount

Decision:
Keep and flag

Reason:
Possible dispute/refund/correction records

# HD-03

Issue:
Negative total amount

Decision:
Keep and flag

Reason:
Requires business validation

# HD-04

Issue:
Potential duplicate trips

Decision:
Deferred

Reason:
No authoritative business key
