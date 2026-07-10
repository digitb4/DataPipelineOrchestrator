"""Tests for DataProcessor — deliberately low coverage (~21%)."""

import pytest
from unittest.mock import patch, MagicMock
from pipeline.processor import DataProcessor


class TestDataProcessor:
    """Basic tests covering only transform logic."""

    def setup_method(self):
        """Set up test fixtures."""
        with patch("pipeline.processor.create_engine"), \
             patch("pipeline.processor.boto3.client"):
            self.processor = DataProcessor.__new__(DataProcessor)
            self.processor.processed_count = 0
            self.processor.error_count = 0
            self.processor.db_engine = MagicMock()
            self.processor.s3_client = MagicMock()
            self.processor.config = {"batch_size": 100}
            self.processor.api_key = "test_key"

    def test_transform_record_basic(self):
        """Test basic record transformation."""
        record = {"name": "test", "amount": "99.99", "source": "api"}
        result = self.processor.transform_record(record)

        assert result["source"] == "API"
        assert result["amount_cents"] == 9999
        assert "processed_at" in result

    def test_transform_record_with_email(self):
        """Test record transformation with email field."""
        record = {"email": "user@example.com", "source": "web"}
        result = self.processor.transform_record(record)

        assert result["email_domain"] == "example.com"

    def test_deduplicate_records(self):
        """Test record deduplication."""
        records = [
            {"id": "1", "name": "first"},
            {"id": "2", "name": "second"},
            {"id": "1", "name": "duplicate"},
        ]
        result = self.processor.deduplicate_records(records, "id")

        assert len(result) == 2
        assert result[0]["name"] == "first"

    def test_validate_schema_valid(self):
        """Test schema validation with valid record."""
        record = {"name": "test", "age": 25}
        schema = {"name": str, "age": int}

        assert self.processor.validate_schema(record, schema) is True

    def test_validate_schema_invalid(self):
        """Test schema validation with invalid record."""
        record = {"name": "test", "age": "not_a_number"}
        schema = {"name": str, "age": int}

        assert self.processor.validate_schema(record, schema) is False

    def test_calculate_metrics(self):
        """Test metrics calculation."""
        self.processor.processed_count = 8
        self.processor.error_count = 2
        records = [{"id": i} for i in range(10)]

        metrics = self.processor.calculate_metrics(records)

        assert metrics["total_records"] == 10
        assert metrics["processed"] == 8
        assert metrics["errors"] == 2
        assert metrics["success_rate"] == 80.0
