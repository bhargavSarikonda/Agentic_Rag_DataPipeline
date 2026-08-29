# Data Quality Failure Runbook

## Failure Pattern
- Null required fields
- Duplicate business keys
- Invalid numeric values
- Quality threshold below configured limit

## Investigation
1. Count invalid records.
2. Calculate invalid percentage.
3. Identify affected source batch.
4. Compare with previous runs.

## Remediation
Quarantine invalid records when business rules permit.
Do not silently delete data.

## Safety
Blocking downstream tasks is safer than loading known bad data.

## Validation
Re-run quality checks and verify the quarantine count.
