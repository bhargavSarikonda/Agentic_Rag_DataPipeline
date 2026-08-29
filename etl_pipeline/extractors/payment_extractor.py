import os
import logging
import pandas as pd

logger = logging.getLogger(__name__)
DATA_DIR = os.getenv("ETL_DATA_DIR", "agentic-etl-data")

class CustomerExtractor:
    """Extractor for customer data."""

    def __init__(self, data_dir: str = DATA_DIR):
        self.data_dir = data_dir

    def extract_customers(self) -> pd.DataFrame:
        file_path = os.path.join(self.data_dir, "source", "customers.csv")
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Customers dataset not found at {file_path}")

        df = pd.read_csv(file_path)
        logger.info(f"Extracted {len(df)} customer records.")
        return df

class PaymentExtractor:
    """Extractor for payment records."""

    def __init__(self, data_dir: str = DATA_DIR):
        self.data_dir = data_dir

    def extract_payments(self, fixture_name: str = None) -> pd.DataFrame:
        if fixture_name:
            file_path = os.path.join(self.data_dir, "bad_data", fixture_name)
            logger.info(f"Extracting payments from failure fixture: {file_path}")
        else:
            file_path = os.path.join(self.data_dir, "source", "payments.csv")
            logger.info(f"Extracting payments from source: {file_path}")

        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Payments dataset not found at {file_path}")

        df = pd.read_csv(file_path)
        logger.info(f"Extracted {len(df)} payment records.")
        return df
