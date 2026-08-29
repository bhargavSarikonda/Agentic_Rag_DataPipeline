import os
import logging
import pandas as pd
from sqlalchemy import create_engine, text
from typing import Optional

logger = logging.getLogger(__name__)

class PostgresLoader:
    """Loads transformed records into PostgreSQL warehouse tables with connection resilience."""

    def __init__(self, db_url: Optional[str] = None):
        if not db_url:
            user = os.getenv("POSTGRES_USER", "airflow")
            pwd = os.getenv("POSTGRES_PASSWORD", "airflow")
            host = os.getenv("POSTGRES_HOST", "localhost")
            port = os.getenv("POSTGRES_PORT", "5432")
            db = os.getenv("POSTGRES_DB", "airflow")
            self.db_url = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
        else:
            self.db_url = db_url

    def test_connection(self) -> bool:
        """Tests if the database connection is healthy."""
        try:
            engine = create_engine(self.db_url, connect_args={"connect_timeout": 3})
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception as e:
            logger.error(f"Database health check failed: {e}")
            return False

    def load_table(self, df: pd.DataFrame, table_name: str, if_exists: str = "append") -> int:
        """Loads a pandas DataFrame into the target PostgreSQL table."""
        try:
            engine = create_engine(self.db_url)
            df.to_sql(name=table_name, con=engine, if_exists=if_exists, index=False, chunksize=1000)
            logger.info(f"Successfully loaded {len(df)} rows into table '{table_name}'.")
            return len(df)
        except Exception as e:
            logger.error(f"Failed loading table '{table_name}': {e}")
            raise
