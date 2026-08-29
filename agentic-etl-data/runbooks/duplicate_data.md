# Duplicate Data Runbook

## Failure Pattern
Duplicate primary/business keys.

## Investigation
1. Group by business key.
2. Count duplicate groups.
3. Compare source batch IDs.

## Remediation
Quarantine duplicate records.
If duplicate delivery is confirmed, process only the canonical batch.

## Safety
Do not delete source data automatically.

## Validation
Verify uniqueness constraints and downstream row counts.
