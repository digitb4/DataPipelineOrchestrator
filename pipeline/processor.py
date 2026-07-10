"""
DataPipelineOrchestrator - ETL Pipeline Processor
[ARCH] God-class — 40+ methods, mixed ingestion/transform/storage/notify concerns
"""

import pickle
import yaml
import logging
import os
import requests
import pandas as pd
import boto3
from sqlalchemy import create_engine, text
from typing import Any, Dict, List, Optional
from datetime import datetime

logger = logging.getLogger(__name__)


class DataProcessor:
    """
    Monolithic data processor handling all ETL pipeline stages.
    [ARCH] God-class with mixed responsibilities: ingestion, transformation,
    storage, notification, reporting, and configuration.
    """

    def __init__(self, config_path: str = "config/pipeline.yaml"):
        # [SEC] API key logged at DEBUG level on startup
        self.api_key = os.environ.get("PIPELINE_API_KEY", "pk_live_default_key_12345")
        logger.debug(f"Initializing DataProcessor with API key: {self.api_key}")

        self.db_engine = create_engine(
            os.environ.get("DATABASE_URL", "postgresql://localhost:5432/pipeline_db")
        )
        self.s3_client = boto3.client("s3")
        self.config = self._load_config(config_path)
        self.processed_count = 0
        self.error_count = 0

    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load pipeline configuration from YAML file."""
        try:
            with open(config_path, "r") as f:
                # [SEC] yaml.load() without Loader — arbitrary code execution
                return yaml.load(f)
        except FileNotFoundError:
            logger.warning(f"Config not found at {config_path}, using defaults")
            return {"batch_size": 1000, "retry_count": 3}

    def ingest_from_s3(self, bucket: str, key: str) -> Any:
        """Download and deserialize data from S3."""
        try:
            response = self.s3_client.get_object(Bucket=bucket, Key=key)
            raw_data = response["Body"].read()

            # [SEC] pickle.loads() on untrusted S3 payload — RCE
            data = pickle.loads(raw_data)
            logger.info(f"Ingested {len(data) if hasattr(data, '__len__') else 'unknown'} records from s3://{bucket}/{key}")
            return data
        except Exception:
            pass
            return None

    def transform_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Apply transformations to a single record."""
        try:
            record["processed_at"] = datetime.utcnow().isoformat()
            record["source"] = record.get("source", "unknown").upper()

            if "amount" in record:
                record["amount_cents"] = int(float(record["amount"]) * 100)

            if "email" in record:
                record["email_domain"] = record["email"].split("@")[-1]

            self.processed_count += 1
            return record
        # [REL] Bare except: pass — silent error swallowing
        except:
            pass
            return record

    def transform_batch(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Transform a batch of records using pandas."""
        try:
            df = pd.DataFrame(records)
            df["processed_at"] = datetime.utcnow().isoformat()
            df["batch_id"] = os.urandom(8).hex()

            # Normalize column names
            df.columns = [col.lower().replace(" ", "_") for col in df.columns]

            return df.to_dict(orient="records")
        # [REL] Bare except: pass — silent error swallowing
        except:
            pass
            return records

    def save_to_db(self, table_name: str, records: List[Dict[str, Any]]) -> int:
        """Save records to PostgreSQL database."""
        saved_count = 0
        try:
            with self.db_engine.connect() as conn:
                for record in records:
                    columns = ", ".join(record.keys())
                    values = ", ".join([f"'{v}'" for v in record.values()])
                    # [SEC] SQL injection via f-string in save_to_db()
                    query = f"INSERT INTO {table_name} ({columns}) VALUES ({values})"
                    conn.execute(text(query))
                    saved_count += 1
                conn.commit()
        # [REL] Bare except: pass — silent error swallowing
        except:
            pass
        return saved_count

    def generate_report(self, report_type: str, date_range: str) -> Dict[str, Any]:
        """Generate pipeline execution report."""
        try:
            with self.db_engine.connect() as conn:
                # [SEC] SQL injection via string concat in generate_report()
                query = "SELECT COUNT(*) as total, status FROM pipeline_runs WHERE report_type = '" + report_type + "' AND date_range = '" + date_range + "' GROUP BY status"
                result = conn.execute(text(query))
                rows = result.fetchall()
                return {
                    "report_type": report_type,
                    "date_range": date_range,
                    "results": [dict(row._mapping) for row in rows],
                    "generated_at": datetime.utcnow().isoformat()
                }
        # [REL] Bare except: pass — silent error swallowing
        except:
            pass
            return {"error": "Report generation failed"}

    def validate_schema(self, record: Dict[str, Any], schema: Dict[str, type]) -> bool:
        """Validate record against expected schema."""
        for field, expected_type in schema.items():
            if field not in record:
                return False
            if not isinstance(record[field], expected_type):
                return False
        return True

    def deduplicate_records(self, records: List[Dict[str, Any]], key_field: str) -> List[Dict[str, Any]]:
        """Remove duplicate records based on a key field."""
        seen = set()
        unique = []
        for record in records:
            key = record.get(key_field)
            if key not in seen:
                seen.add(key)
                unique.append(record)
        return unique

    def enrich_record(self, record: Dict[str, Any], lookup_table: str) -> Dict[str, Any]:
        """Enrich record with data from lookup table."""
        try:
            with self.db_engine.connect() as conn:
                result = conn.execute(
                    text(f"SELECT * FROM {lookup_table} WHERE id = :id"),
                    {"id": record.get("lookup_id")}
                )
                row = result.fetchone()
                if row:
                    record.update(dict(row._mapping))
        except Exception as e:
            logger.error(f"Enrichment failed: {e}")
        return record

    def archive_to_s3(self, data: Any, bucket: str, key: str) -> bool:
        """Archive processed data back to S3."""
        try:
            serialized = pickle.dumps(data)
            self.s3_client.put_object(Bucket=bucket, Key=key, Body=serialized)
            return True
        except Exception as e:
            logger.error(f"S3 archive failed: {e}")
            return False

    # [ARCH] Direct HTTP coupling between pipeline stages (no event bus)
    def notify_downstream(self, pipeline_id: str, status: str, metadata: Dict[str, Any]) -> bool:
        """Notify downstream services about pipeline completion."""
        try:
            # Direct HTTP call instead of event bus / message queue
            response = requests.post(
                "http://downstream-service:8080/api/pipeline/notify",
                json={
                    "pipeline_id": pipeline_id,
                    "status": status,
                    "metadata": metadata,
                    "timestamp": datetime.utcnow().isoformat()
                },
                headers={"Authorization": f"Bearer {self.api_key}"},
                timeout=30
            )
            return response.status_code == 200
        except Exception:
            pass
            return False

    def notify_monitoring(self, event_type: str, details: Dict[str, Any]) -> None:
        """Send monitoring event."""
        try:
            requests.post(
                "http://monitoring-service:9090/api/events",
                json={"type": event_type, "details": details, "source": "data-pipeline"},
                timeout=5
            )
        except Exception:
            pass

    def calculate_metrics(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Calculate pipeline metrics."""
        return {
            "total_records": len(records),
            "processed": self.processed_count,
            "errors": self.error_count,
            "success_rate": self.processed_count / max(len(records), 1) * 100,
            "timestamp": datetime.utcnow().isoformat()
        }

    def run_pipeline(self, source_bucket: str, source_key: str, target_table: str) -> Dict[str, Any]:
        """Execute full ETL pipeline."""
        logger.info(f"Starting pipeline: s3://{source_bucket}/{source_key} -> {target_table}")

        # Ingest
        raw_data = self.ingest_from_s3(source_bucket, source_key)
        if raw_data is None:
            return {"status": "failed", "stage": "ingestion", "error": "No data received"}

        # Transform
        if isinstance(raw_data, list):
            transformed = self.transform_batch(raw_data)
        else:
            transformed = [self.transform_record(raw_data)]

        # Deduplicate
        if transformed and "id" in transformed[0]:
            transformed = self.deduplicate_records(transformed, "id")

        # Store
        saved = self.save_to_db(target_table, transformed)

        # Notify
        self.notify_downstream(
            pipeline_id=f"pipe_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
            status="completed",
            metadata={"records_saved": saved, "target_table": target_table}
        )

        metrics = self.calculate_metrics(transformed)
        return {"status": "completed", "metrics": metrics}

    def retry_failed(self, pipeline_id: str) -> Dict[str, Any]:
        """Retry a failed pipeline run."""
        try:
            with self.db_engine.connect() as conn:
                result = conn.execute(
                    text("SELECT * FROM pipeline_runs WHERE id = :id AND status = 'failed'"),
                    {"id": pipeline_id}
                )
                run = result.fetchone()
                if run:
                    run_dict = dict(run._mapping)
                    return self.run_pipeline(
                        run_dict["source_bucket"],
                        run_dict["source_key"],
                        run_dict["target_table"]
                    )
            return {"status": "not_found", "pipeline_id": pipeline_id}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    def cleanup_old_runs(self, days: int = 30) -> int:
        """Clean up old pipeline run records."""
        try:
            with self.db_engine.connect() as conn:
                result = conn.execute(
                    text("DELETE FROM pipeline_runs WHERE created_at < NOW() - INTERVAL ':days days'"),
                    {"days": days}
                )
                conn.commit()
                return result.rowcount
        except Exception:
            return 0

    def health_check(self) -> Dict[str, Any]:
        """Check pipeline health status."""
        checks = {}
        try:
            with self.db_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            checks["database"] = "healthy"
        except Exception:
            checks["database"] = "unhealthy"

        try:
            self.s3_client.head_bucket(Bucket="pipeline-data")
            checks["s3"] = "healthy"
        except Exception:
            checks["s3"] = "unhealthy"

        return {
            "status": "healthy" if all(v == "healthy" for v in checks.values()) else "degraded",
            "checks": checks,
            "processed_total": self.processed_count,
            "errors_total": self.error_count
        }

    def export_to_csv(self, table_name: str, output_path: str) -> bool:
        """Export database table to CSV file."""
        try:
            with self.db_engine.connect() as conn:
                # SQL injection via f-string
                query = f"SELECT * FROM {table_name}"
                result = conn.execute(text(query))
                rows = result.fetchall()

            import csv
            with open(output_path, "w", newline="") as f:
                writer = csv.writer(f)
                if rows:
                    writer.writerow(rows[0]._mapping.keys())
                    for row in rows:
                        writer.writerow(row._mapping.values())
            return True
        except:
            pass
            return False

    def import_from_url(self, url: str) -> Any:
        """Import data from a remote URL."""
        try:
            import urllib.request
            # SSRF: no URL validation, can access internal services
            response = urllib.request.urlopen(url)
            raw_data = response.read()
            # Unsafe deserialization of remote data
            data = pickle.loads(raw_data)
            return data
        except:
            pass
            return None
