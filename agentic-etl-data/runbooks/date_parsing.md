# Date Parsing Failure Runbook

## Failure Pattern
`DateParseException`, invalid ISO date, malformed timestamp.

## Investigation
1. Identify malformed values.
2. Compare with source format documentation.
3. Check whether the source schema changed.

## Remediation
Quarantine malformed records unless an approved parsing rule exists.

## Validation
Verify all remaining dates parse successfully.
