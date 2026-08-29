# Database Connection Failure Runbook

## Failure Pattern
Typical errors:
- `psycopg2.OperationalError`
- `connection refused`
- `connection timeout`

## Investigation
1. Check database health.
2. Check host and port configuration.
3. Check recent database restart events.
4. Test connectivity from the Airflow worker.

## Remediation
- If the database is healthy and the error appears transient, retry the failed Airflow task.
- If repeated three times, escalate.

## Safety
Retrying a failed task is LOW risk when the ETL operation is idempotent.
Never change production database configuration automatically.

## Validation
Confirm the task succeeds and row counts match expected values.
