# DataPipelineOrchestrator

ETL pipeline orchestrator ingesting from S3, transforming with pandas, writing to PostgreSQL and ClickHouse.

## Stack

- Python 3.11
- FastAPI
- SQLAlchemy 2.0
- pandas / numpy
- boto3 (S3)
- PostgreSQL + ClickHouse

## Setup

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Running

```bash
uvicorn main:app --reload
```

## Testing

```bash
pytest --cov=pipeline tests/
```

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | /api/v1/upload | Upload data file |
| POST | /api/v1/pipeline/run | Trigger pipeline |
| GET | /api/v1/pipeline/health | Health check |
| POST | /api/v1/pipeline/retry/{id} | Retry failed run |
| GET | /api/v1/reports/{type} | Generate report |
| POST | /api/v1/pipeline/cleanup | Clean old runs |

<!-- SonarCloud PR analysis trigger -->
