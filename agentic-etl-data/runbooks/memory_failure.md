# Memory Failure Runbook

## Failure Pattern
- `OutOfMemoryError`
- process killed
- worker memory exhausted

## Investigation
1. Check input volume.
2. Check current memory allocation.
3. Check whether data skew caused the spike.
4. Compare with historical runs.

## Remediation
Recommend partitioning, chunking, or resource adjustment.

## Safety
HIGH risk for production resource changes. Human approval is mandatory.

## Validation
Run on a controlled batch and compare output counts.
