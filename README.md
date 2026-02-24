# agriCloud

Stage-based Sentinel-2 processing pipeline for field-level vegetation analytics.

This application ingests field boundaries, discovers Sentinel-2 L2A scenes, applies cloud-aware filtering, computes `EVI` and `LSWI`, and produces GeoTIFF outputs plus summary and run-level quality/performance reports.

## Documentation

- `README.md`: full application overview, local run flow, outputs, and operations.
- `READMEAWS.md`: detailed AWS productionization architecture, scaling, storage, and deployment guidance.

## What the application does

1. Reads field boundaries from `*_field.geojson`.
2. Finds Sentinel-2 scenes for each field and date range.
3. Filters and validates input quality.
4. Processes each `field_id + item_id` scene task.
5. Writes per-scene TIFF outputs (`EVI`, `LSWI`).
6. Writes per-field summaries and run-level manifests/reports.

## End-to-end architecture

The application is designed as three stages:

1. Stage A: Discovery and task generation
- File: `src/agricloud/pipeline.py` (`_run_stage_a`)
- Responsibilities:
  - discover field files
  - validate field geometry
  - query STAC for candidate scenes
  - generate `SceneTask` records
  - write Stage A artifacts

2. Stage B: Scene processing
- File: `src/agricloud/pipeline.py` (`_run_stage_b`, `_process_task_worker`)
- Responsibilities:
  - process each `field_id + item_id`
  - run cloud masking + index computation
  - write scene GeoTIFF outputs
  - write task-level outcomes

3. Stage C: Finalization and reporting
- File: `src/agricloud/pipeline.py` (`_run_stage_c`)
- Responsibilities:
  - aggregate per-scene outcomes
  - write per-field summary CSV/JSON
  - apply quality gates
  - write run manifest + quality + performance reports

## Main code map

- `src/agricloud/cli.py`
  - local CLI entrypoint: `agricloud`
- `src/agricloud/pipeline.py`
  - stage orchestration, task model, reporting
- `src/agricloud/processing.py`
  - raster loading, cloud masking, EVI/LSWI calculation
- `src/agricloud/aws_entrypoints.py`
  - AWS stage entrypoints:
    - `agricloud-aws stage-a-enqueue`
    - `agricloud-aws stage-b-worker`
    - `agricloud-aws stage-c-finalize`
  - includes Stage B S3 cache reuse support
- `aws/terraform/`
  - infrastructure as code for S3, SQS, Batch, ECR, IAM, logs
- `docker/`
  - container image build for AWS workers for batch processing.

## Tools used

### Core
- `Python 3.11+`

### CLI and packaging
- `click`
- `setuptools`
- `pyproject.toml`

### Geospatial and raster
- `geopandas`
- `shapely`
- `pystac-client`
- `pystac`
- `rasterio`
- `rioxarray`
- `numpy`
- `pandas`

### AWS and infrastructure
- `boto3`
- `AWS S3`
- `AWS SQS` (+ DLQ)
- `AWS Batch` (Fargate Spot)
- `AWS ECR`
- `CloudWatch Logs`
- `Terraform`

### Dev and quality
- `Docker`
- `pytest`
- `ruff`
- `mypy`

## Local execution

### Setup

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e .[dev]
```

### Run

```powershell
agricloud --fields-dir field_data --output-dir outputs --start-date 2025-01-01 --end-date 2026-02-19 --scene-workers 6
```

### Dry run (discovery/search only)

```powershell
agricloud --dry-run --fields-dir field_data --output-dir outputs --start-date 2025-01-01 --end-date 2026-02-19
```

### Useful tuning options

- `--max-items-per-field`
- `--max-scene-cloud-cover`
- `--min-valid-pixel-ratio`
- `--min-scenes-per-field`
- `--max-scene-failure-rate`
- `--scene-workers` #this is for parallel processing
- `--log-level`

## Output structure

```text
outputs/
  runs/{run_id}/
    stage_a/
      candidate_tasks.jsonl
      field_issues.json
      stage_errors.json
      stage_metrics.json
    stage_b/
      task_results.jsonl
      task_results_worker-<pid>.jsonl
    curated/
      field_id={field_id}/
        scenes/
          {acquisition_date}_{item_id}_evi.tif
          {acquisition_date}_{item_id}_lswi.tif
        summary/
          summary_{field_id}.csv
          summary_{field_id}.json
    run_manifest.json
    quality_report.json
    performance_report.json
```

## Quality and performance model

### Quality filters/gates

- scene cloud cover threshold
- minimum valid pixel ratio
- minimum processed scenes per field
- maximum failure rate per field

### Run-level reports

- `run_manifest.json`: run config, field results, errors
- `quality_report.json`: threshold checks and gate pass/fail
- `performance_report.json`: throughput and latency metrics

## AWS execution model

The same Stage A/B/C design is used in AWS.

1. Stage A enqueue (`agricloud-aws stage-a-enqueue`)
- discovers tasks and pushes to SQS

2. Stage B workers (`agricloud-aws stage-b-worker`)
- workers consume SQS messages and process scene tasks in parallel

3. Stage C finalize (`agricloud-aws stage-c-finalize`)
- aggregates Stage B results and writes final reports

Detailed AWS docs:
- `READMEAWS.md`

## Stage B S3 cache reuse (AWS)

If the same scene result already exists in S3 from a previous run, Stage B can reuse it instead of recomputing.

Environment variables:
- `AGRICLOUD_S3_BUCKET` (enables cache reuse)
- `AGRICLOUD_S3_CACHE_PREFIX` (optional, default `cache/stage_b_v1`)

Behavior:
1. worker checks S3 for cached `EVI`, `LSWI`, and cached result JSON
2. on cache hit, it downloads TIFFs and reuses result metadata
3. on cache miss, it computes and uploads outputs to cache

## Infrastructure quick start (AWS)

### Build image

```powershell
docker build -f docker/Dockerfile -t agricloud:latest .
```

### Push to Elastic Container Registry

```powershell
aws ecr get-login-password --region us-west-2 | docker login --username AWS --password-stdin <account>.dkr.ecr.us-west-2.amazonaws.com
docker tag agricloud:latest <account>.dkr.ecr.us-west-2.amazonaws.com/agricloud-dev-pipeline:latest
docker push <account>.dkr.ecr.us-west-2.amazonaws.com/agricloud-dev-pipeline:latest
```

### Provision infrastructure

```powershell
cd aws/terraform
terraform init
terraform apply -var "container_image=<account>.dkr.ecr.us-west-2.amazonaws.com/agricloud-dev-pipeline:latest"
```

## Scalability notes

- Unit of work is `field_id + item_id`.
- Queue-based Stage B enables horizontal scaling.
- Partial failures are isolated to task-level retries.
- Designed for local runs and AWS scale-out to large field counts.

## Known operational realities

- STAC or COG endpoint/network issues can cause transient failures.
- DNS/network retries are expected in real-world runs.
- Quality thresholds can reduce output count but improve reliability.

## Testing

```powershell
pytest
```
