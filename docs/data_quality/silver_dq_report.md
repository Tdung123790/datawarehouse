# Silver Layer Data Quality Report

Dataset:
NYC Yellow Taxi
2025-01 to 2026-08

## PASS

- accepted_values (vendor_id)
- accepted_values (payment_type)
- not_null
- unique zone_id
- relationships (pickup/dropoff zones)
- trip_distance_non_negative

## FAIL

### DQ-01 Invalid Trip Time

Rule:
dropoff_datetime > pickup_datetime

Affected rows:
2245

Action:
Excluded from downstream demand/revenue marts.

Evidence:
invalid_trip_time.csv

## UNDER INVESTIGATION

### DQ-02 Negative Fare Amount

Affected rows:
3005984

Status:
Retained and flagged.

### DQ-03 Negative Total Amount

Affected rows:
1135556

Status:
Retained and flagged.

## DEFERRED

### DQ-04 Duplicate Validation

Reason:
No trusted trip business key available.