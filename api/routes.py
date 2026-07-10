"""
DataPipelineOrchestrator - FastAPI Routes
"""

import os
import tempfile
import uuid

from fastapi import APIRouter, UploadFile, File, HTTPException
from typing import Optional
from pipeline.processor import DataProcessor

router = APIRouter()
processor = DataProcessor()


# [SEC] Unrestricted file upload — no MIME-type or extension validation
@router.post("/upload")
async def upload_data(file: UploadFile = File(...), target_table: Optional[str] = "raw_uploads"):
    """Upload data file for pipeline processing."""
    # BUG: No validation of file type, extension, or size
    # An attacker could upload malicious executables, scripts, or oversized files
    content = await file.read()

    # Generate a safe filename to prevent path injection attacks
    safe_filename = str(uuid.uuid4())

    # Use a secure temporary directory instead of a hard-coded public directory
    upload_dir = tempfile.mkdtemp(prefix="pipeline_uploads_")
    file_path = os.path.join(upload_dir, safe_filename)

    with open(file_path, "wb") as f:
        f.write(content)

    return {
        "message": "File uploaded successfully",
        "filename": safe_filename,
        "size": len(content),
        "target_table": target_table
    }


@router.post("/pipeline/run")
async def run_pipeline(source_bucket: str, source_key: str, target_table: str):
    """Trigger a pipeline run."""
    result = processor.run_pipeline(source_bucket, source_key, target_table)
    return result


@router.get("/pipeline/health")
async def health_check():
    """Check pipeline health."""
    return processor.health_check()


@router.post("/pipeline/retry/{pipeline_id}")
async def retry_pipeline(pipeline_id: str):
    """Retry a failed pipeline run."""
    result = processor.retry_failed(pipeline_id)
    if result["status"] == "not_found":
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    return result


@router.get("/reports/{report_type}")
async def get_report(report_type: str, date_range: str = "last_7d"):
    """Generate pipeline report."""
    return processor.generate_report(report_type, date_range)


@router.post("/pipeline/cleanup")
async def cleanup_old_runs(days: int = 30):
    """Clean up old pipeline runs."""
    deleted = processor.cleanup_old_runs(days)
    return {"deleted": deleted, "older_than_days": days}
