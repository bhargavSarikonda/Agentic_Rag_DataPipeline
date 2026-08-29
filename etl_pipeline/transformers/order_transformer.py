import logging
import pandas as pd
from typing import Dict, Any, Optional

logger = logging.getLogger(__name__)

class ColumnNotFoundException(Exception):
    """Raised when an expected schema column is missing."""
    pass

class DuplicateOrderException(Exception):
    """Raised when duplicate orders are detected exceeding tolerance."""
    pass

class DateParsingError(Exception):
    """Raised when date parsing fails on corrupted timestamp formats."""
    pass

class OrderTransformer:
    """Transforms and normalizes orders data with schema validation and error raising."""

    def __init__(self, column_mappings: Optional[Dict[str, str]] = None):
        # Allow dynamic schema mapping patch from Agent remediation
        self.column_mappings = column_mappings or {}

    def transform(self, df: pd.DataFrame, deduplicate: bool = False, quarantine_dlq: bool = False) -> pd.DataFrame:
        df_out = df.copy()

        # Apply any dynamic column alias mappings (e.g. customer_identifier -> customer_id)
        if self.column_mappings:
            logger.info(f"Applying schema column mapping: {self.column_mappings}")
            df_out.rename(columns=self.column_mappings, inplace=True)

        # 1. Schema Validation
        required_cols = ["order_id", "customer_id", "order_date", "total_amount", "status"]
        for col in required_cols:
            if col not in df_out.columns:
                raise ColumnNotFoundException(
                    f"ColumnNotFoundException: '{col}' missing from orders schema. Found columns: {list(df_out.columns)}"
                )

        # 2. Duplicate Check
        duplicates = df_out[df_out.duplicated(subset=["order_id"], keep=False)]
        if len(duplicates) > 0:
            if deduplicate or quarantine_dlq:
                logger.warning(f"Quarantining/dropping {len(duplicates)} duplicate order records.")
                df_out = df_out.drop_duplicates(subset=["order_id"], keep="first")
            else:
                raise DuplicateOrderException(
                    f"DuplicateOrderException: Found {len(duplicates)} duplicate order_ids in batch."
                )

        # 3. Date Parsing
        try:
            df_out["order_date"] = pd.to_datetime(df_out["order_date"], errors="raise")
        except Exception as e:
            raise DateParsingError(f"DateParsingError: Failed parsing order_date timestamps. Root error: {str(e)}")

        # 4. Numeric & Status Hygiene
        df_out["total_amount"] = pd.to_numeric(df_out["total_amount"], errors="coerce").fillna(0.0)
        df_out["status"] = df_out["status"].fillna("PENDING").astype(str).str.upper()

        logger.info(f"Successfully transformed {len(df_out)} orders.")
        return df_out
