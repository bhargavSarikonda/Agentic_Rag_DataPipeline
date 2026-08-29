# Agentic RAG ETL Dataset

This dataset is designed for an Agentic RAG / self-healing ETL project using:

- Python
- Apache Airflow
- Docker
- PostgreSQL
- LangGraph
- Vector database such as Qdrant
- LLM
- Human-in-the-loop remediation

## Directory structure

```text
agentic-etl-data/
├── source/
├── bad_data/
├── logs/
├── incidents/
├── runbooks/
└── agent_test_cases.json
```

## Main source files

- `source/customers.csv` — 10,000 customers
- `source/products.csv` — 1,000 products
- `source/orders.csv` — 100,000 orders
- `source/order_items.csv` — 100,000 order items
- `source/payments.csv` — 100,000 payments

## Failure fixtures

- duplicate_orders.csv
- null_customer_ids.csv
- invalid_amounts.csv
- schema_changed_orders.csv
- corrupted_dates.csv
- failure_scenarios.csv

## RAG knowledge base

Put `runbooks/*.md` and the historical incident JSON into your vector database.

Recommended metadata:

```json
{
  "document_type": "runbook",
  "failure_type": "database_connection_failure",
  "risk_level": "LOW",
  "source": "database_failure.md"
}
```

## Suggested Agent workflow

```text
Airflow
  -> ETL
  -> logs
  -> failure detector
  -> Agent
  -> RAG retrieval
  -> diagnosis
  -> remediation proposal
  -> human approval
  -> allowlisted tool
  -> validation
  -> incident record
```

## Safety

Do not give the LLM arbitrary shell access.

Use explicit tools such as:

- get_task_logs()
- get_dag_status()
- retry_airflow_task()
- check_database_health()
- restart_allowlisted_container()
- validate_pipeline()

All remediation actions should be human-approved during the MVP.
