import os
import logging
import pandas as pd
from typing import Optional

logger = logging.getLogger(__name__)

DATA_DIR = os.getenv("ETL_DATA_DIR", "agentic-etl-data")

class OrderExtractor:
    """Extractor for order transactions supporting clean source and bad_data fixtures."""

    def __init__(self, data_dir: str = DATA_DIR):
        self.data_dir = data_dir

    def extract_orders(self, fixture_name: Optional[str] = None) -> pd.DataFrame:
        """Extract orders from either primary source or a test failure fixture."""
        if fixture_name:
            file_path = os.path.join(self.data_dir, "bad_data", fixture_name)
            logger.info(f"Extracting orders from failure fixture: {file_path}")
        else:
            file_path = os.path.join(self.data_dir, "source", "orders.csv")
            logger.info(f"Extracting orders from source: {file_path}")

        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Orders dataset not found at {file_path}")

        df = pd.read_csv(file_path)
        logger.info(f"Extracted {len(df)} order records.")
        return df

    def extract_order_items(self) -> pd.DataFrame:
        """Extract order items dataset."""
        file_path = os.path.join(self.data_dir, "source", "order_items.csv")
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Order items dataset not found at {file_path}")

        df = pd.read_csv(file_path)
        logger.info(f"Extracted {len(df)} order item records.")
        return df
