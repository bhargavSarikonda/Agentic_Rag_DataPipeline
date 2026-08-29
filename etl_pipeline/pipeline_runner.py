import sys
import logging
import argparse
import pandas as pd
from typing import Optional

from etl_pipeline.extractors.order_extractor import OrderExtractor
from etl_pipeline.extractors.customer_extractor import CustomerExtractor
from etl_pipeline.extractors.payment_extractor import PaymentExtractor
from etl_pipeline.transformers.order_transformer import OrderTransformer
from etl_pipeline.loaders.postgres_loader import PostgresLoader
from etl_pipeline.quality.data_validator import DataValidator

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("ETLPipelineRunner")

def run_extract_stage(fixture: Optional[str] = None) -> pd.DataFrame:
    logger.info("Executing ETL Stage: EXTRACT")
    extractor = OrderExtractor()
    return extractor.extract_orders(fixture_name=fixture)

def run_transform_stage(df: pd.DataFrame, deduplicate: bool = False, quarantine_dlq: bool = False) -> pd.DataFrame:
    logger.info("Executing ETL Stage: TRANSFORM")
    transformer = OrderTransformer()
    return transformer.transform(df, deduplicate=deduplicate, quarantine_dlq=quarantine_dlq)

def run_quality_stage(df: pd.DataFrame):
    logger.info("Executing ETL Stage: DATA_QUALITY")
    validator = DataValidator()
    return validator.validate_orders(df)

def run_load_stage(df: pd.DataFrame, table_name: str = "customer_orders_clean"):
    logger.info("Executing ETL Stage: LOAD")
    loader = PostgresLoader()
    return loader.load_table(df, table_name=table_name)

def run_full_pipeline(fixture: Optional[str] = None, deduplicate: bool = False, quarantine_dlq: bool = False):
    logger.info(f"Starting Full ETL Pipeline Run (fixture={fixture})...")
    df_raw = run_extract_stage(fixture=fixture)
    df_transformed = run_transform_stage(df_raw, deduplicate=deduplicate, quarantine_dlq=quarantine_dlq)
    run_quality_stage(df_transformed)
    run_load_stage(df_transformed)
    logger.info("ETL Pipeline completed successfully!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Agentic ETL Pipeline Runner")
    parser.add_argument("--stage", choices=["extract", "transform", "quality", "load", "all"], default="all")
    parser.add_argument("--fixture", type=str, default=None, help="Fixture name in bad_data (e.g. duplicate_orders.csv)")
    parser.add_argument("--deduplicate", action="store_true", help="Enable deduplication during transformation")
    parser.add_argument("--quarantine_dlq", action="store_true", help="Enable DLQ quarantining")
    args = parser.parse_args()

    try:
        if args.stage == "all":
            run_full_pipeline(fixture=args.fixture, deduplicate=args.deduplicate, quarantine_dlq=args.quarantine_dlq)
        elif args.stage == "extract":
            df = run_extract_stage(fixture=args.fixture)
            print(f"Extracted {len(df)} rows.")
        else:
            print(f"Run stage: {args.stage}")
    except Exception as e:
        logger.error(f"ETL Pipeline Stage Failed: {e}", exc_info=True)
        sys.exit(1)
