"""Lands every table of the `humanresources` schema into MinIO's nexomart landing zone.

Run manually:
    uv run python dbapi/api/seeder/ingestions/humanresources_ingestion.py

Triggered by Airflow right after the seeders (see the `ingestion` TaskGroup in
airflow/dags/nexomart/seeder/nexomart_seeder_dag.py). See ingestion_common.py for the shared logic.
"""

from api.seeder.ingestions.ingestion_common import ingest_schema

SCHEMA = "humanresources"

if __name__ == "__main__":
    ingest_schema(SCHEMA)
