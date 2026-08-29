# Object Store Permission Failure Runbook

## Failure Pattern
`AccessDenied`, `403`, unauthorized object-store access.

## Investigation
1. Identify the service identity.
2. Identify bucket/container and object.
3. Verify whether permissions recently changed.

## Remediation
Escalate to the platform/security team.

## Safety
HIGH risk. The Agent must NOT grant IAM permissions or modify production security policies.

## Validation
After an authorized change, perform a read-only connectivity test.
