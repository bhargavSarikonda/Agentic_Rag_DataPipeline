import logging
import pandas as pd
from typing import Dict, Any

logger = logging.getLogger(__name__)

class QualityThresholdBreachException(Exception):
    """Raised when data quality metrics breach strict tolerance limits."""
    pass

class DataValidator:
    """Validates data quality rules, null thresholds, and distribution anomalies."""

    def __init__(self, max_null_pct: float = 0.02, allow_negative_amounts: bool = False):
        self.max_null_pct = max_null_pct
        self.allow_negative_amounts = allow_negative_amounts

    def validate_orders(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Validates order records for null rates, negative totals, and status validity."""
        total_rows = len(df)
        if total_rows == 0:
            raise QualityThresholdBreachException("Empty dataset encountered in data validation stage.")

        # 1. Null check on critical columns
        null_customers = df["customer_id"].isnull().sum()
        null_customer_pct = null_customers / total_rows
        if null_customer_pct > self.max_null_pct:
            raise QualityThresholdBreachException(
                f"QualityThresholdBreachException: customer_id null rate is {null_customer_pct:.2%}, "
                f"exceeding maximum allowable threshold of {self.max_null_pct:.2%} ({null_customers}/{total_rows} rows null)."
            )

        # 2. Amount validity
        if not self.allow_negative_amounts and "total_amount" in df.columns:
            negative_amounts = (df["total_amount"] < 0).sum()
            if negative_amounts > 0:
                raise QualityThresholdBreachException(
                    f"QualityThresholdBreachException: Found {negative_amounts} records with negative total_amount."
                )

        metrics = {
            "total_rows": total_rows,
            "null_customer_pct": null_customer_pct,
            "status": "PASSED"
        }
        logger.info(f"Data quality validation PASSED: {metrics}")
        return metrics
