# Schema Mismatch Runbook

## Failure Pattern
Typical errors:
- `ColumnNotFoundException`
- missing column
- unexpected column name
- schema validation failure

## Investigation
1. Compare source schema with expected schema.
2. Search historical incidents for the same field.
3. Determine whether a rename, addition, or removal occurred.

## Remediation
Create a proposed mapping only after confirming semantic equivalence.
Example:
`customer_identifier -> customer_id`

## Safety
Schema changes are MEDIUM/HIGH risk.
Do not alter production schema automatically.

## Validation
Run schema validation and a sample transformation before production load.
