# Quality Threshold Runbook

## Failure Pattern
A configured metric falls below the accepted threshold.

Examples:
- Payment success rate < 95%
- Null rate > 1%
- Duplicate rate > 0.1%

## Remediation
Stop downstream loads and investigate.

## Safety
Never bypass a quality gate just to make the DAG green.

## Validation
Re-run quality metrics after remediation.
