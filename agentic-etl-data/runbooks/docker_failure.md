# Docker Container Failure Runbook

## Failure Pattern
- Container exited unexpectedly
- Non-zero exit code
- Worker unavailable

## Investigation
1. Read the last 200 container log lines.
2. Check exit code.
3. Check memory and CPU usage.
4. Check whether the failure is transient.

## Remediation
Restart only an allowlisted ETL worker/container after human approval.

## Validation
Confirm container health and rerun the failed Airflow task.
