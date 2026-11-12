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

917,987

Action:

Retained in Silver layer with quality flags.

Excluded from downstream Gold marts through:

- is_valid_trip_time
- is_valid_for_demand_analysis
- is_valid_for_revenue_analysis

Evidence:

invalid_records.csv (generated locally via check_invalid.py)

## UNDER INVESTIGATION

### DQ-02 Negative Fare Amount

Affected rows:

3,005,984

Status:

Retained and flagged.

### DQ-03 Negative Total Amount

Affected rows:

1,135,556

Status:

Retained and flagged.

## DEFERRED

### DQ-04 Duplicate Validation

Reason:

No trusted trip business key available.

Current candidate business key:

(vendor_id,
pickup_datetime,
dropoff_datetime,
pu_location_id,
do_location_id,
fare_amount,
total_amount,
passenger_count)

Decision:

Duplicate validation deferred pending business-key confirmation.
