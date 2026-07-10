"""
DataPipelineOrchestrator - Main Application
"""

from fastapi import FastAPI
from api.routes import router

app = FastAPI(
    title="DataPipelineOrchestrator",
    description="ETL pipeline orchestrator for S3 ingestion, transformation, and database storage",
    version="1.0.0"
)

app.include_router(router, prefix="/api/v1")


@app.get("/health")
async def root_health():
    return {"status": "ok", "service": "DataPipelineOrchestrator"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)
