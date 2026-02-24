# AWS Productionized Design for agriCloud

This document explains the recommended AWS productionized implementation in this codebase and how each part works together.

Code references:
- `src/agricloud/aws_entrypoints.py`
- `src/agricloud/pipeline.py`
- `src/agricloud/processing.py`
- `aws/terraform/main.tf`
- `docker/Dockerfile`

## 1. Architecture decisions

### Decision A: Split into Stage A, Stage B, Stage C
Implemented in `src/agricloud/pipeline.py` via `_run_stage_a`, `_run_stage_b`, `_run_stage_c`.

Why:
- Stage A is metadata/search heavy (STAC), cheap compute
- Stage B is raster heavy (GDAL/rasterio), expensive compute + network I/O
- Stage C is aggregation/reporting heavy, cheap compute

Benefit:
- independent scaling and retries
- cleaner failure isolation
- easier observability per stage

### Decision B: Task unit = `field_id + item_id`
Represented by `SceneTask` dataclass in `src/agricloud/pipeline.py`.

Why:
- each scene failure is isolated
- retries are small and targeted
- horizontal fan-out is straightforward

### Decision C: Queue decoupling for Stage B
Implemented in `src/agricloud/aws_entrypoints.py`:
- `stage-a-enqueue` pushes tasks to SQS
- `stage-b-worker` consumes from SQS and processes tasks

Why:
- producers and workers can scale independently
- queue absorbs traffic spikes
- DLQ handles poison/failing messages safely

### Decision D: Idempotent run-oriented storage
All outputs are run-scoped under `runs/<run_id>/...`.

Why:
- reproducibility
- auditability
- restart/resume support

## 2. How this is productionized in AWS

### Infrastructure layer (Terraform)
`aws/terraform/main.tf` provisions:
- S3 bucket with versioning and SSE (`aws_s3_bucket.pipeline`, `aws_s3_bucket_versioning.pipeline`)
- SQS main queue + DLQ (`aws_sqs_queue.stage_b_tasks`, `aws_sqs_queue.stage_b_dlq`)
- ECR repo (`aws_ecr_repository.pipeline`)
- AWS Batch Fargate Spot environment (`aws_batch_compute_environment.fargate_spot`)
- Batch queue + job definition (`aws_batch_job_queue.main`, `aws_batch_job_definition.pipeline`)
- IAM roles/policies for Batch and workers
- CloudWatch log group for runtime logs

### Runtime layer (container entrypoints)
Implemented in `src/agricloud/aws_entrypoints.py`.

1. `agricloud-aws stage-a-enqueue`
- builds `PipelineConfig`
- runs Stage A discovery (`_run_stage_a`)
- serializes `SceneTask` + STAC item payload
- sends task messages to SQS in batches

2. `agricloud-aws stage-b-worker`
- long-polls SQS
- reconstructs task, field geometry, config
- calls `_process_task_worker`
- appends task outcomes to `stage_b` JSONL
- deletes SQS message after success

3. `agricloud-aws stage-c-finalize`
- reads Stage B task results
- rebuilds field map from geojson files
- calls `_run_stage_c`
- writes final run artifacts/reports

### Compute execution model
- Batch runs many containers of `stage-b-worker`
- each worker handles multiple messages (`--max-tasks`)
- concurrency is controlled by Batch queue + compute env max vCPU

## 3. Storage structure (S3 organization)

Recommended structure:

```text
s3://<bucket>/
  config/
    fields/
      <field_id>.geojson
  runs/
    <run_id>/
      stage_a/
        candidate_tasks.jsonl
        stage_metrics.json
        stage_errors.json
        field_issues.json
        enqueue_report.json
      stage_b/
        task_results.jsonl
        task_results_worker-<pid>.jsonl
        task_errors.jsonl
      curated/
        field_id=<field_id>/
          scenes/
            <acq_date>_<item_id>_evi.tif
            <acq_date>_<item_id>_lswi.tif
          summary/
            summary_<field_id>.csv
            summary_<field_id>.json
      run_manifest.json
      quality_report.json
      performance_report.json
```

Storage policies:
- lifecycle old Stage B intermediates to cheaper tiers
- keep run manifest/reports longer for governance
- keep deterministic keys for idempotent reruns

## 4. Scalability considerations for 1,000+ fields

At 1,000+ fields, the main challenge is not Python logic. The bottleneck is the product of:
- number of fields
- scenes per field in the date window
- remote raster read latency
- retry rate from network/transient failures

For scale planning, let's think in task volume first:
- total Stage B tasks ~= `fields * average_scenes_per_field`
- example: `1,000 fields * 40 scenes = 40,000 field-scene tasks`

If average task runtime is 45 seconds, then:
- serial runtime ~= 500 hours
- with 200 parallel workers, wall-clock target ~= 2.5-4.0 hours (plus queue/retry overhead)

### 4.1 Scaling model by stage

1. Stage A (metadata search)
- scaling by partitioning fields into shards (for example, 10 Stage A jobs each handling 100 fields)
- keeping Stage A stateless and fast; only emit tasks and metadata artifacts
- running Stage A close to STAC endpoint network-wise and cap request bursts

2. Stage B (heavy compute)
- this is the dominant cost/time stage
- using SQS-backed workers so compute scales independently from discovery
- keep task unit as `field_id + item_id` to preserve retry isolation

3. Stage C (finalize)
- single lightweight aggregation step
- depends on Stage B completion, but compute footprint is small
- can be rerun safely because inputs are persisted task results

### 4.2 Batch sizing strategy

For Stage B workers, tune in this order:

1. Right-size container resources
- starting with 2 vCPU / 8 GB (current default)
- moving to 4 vCPU / 16 GB only if per-task runtime drops enough to justify cost

2. Increase parallel workers gradually
- ramping concurrency in steps (e.g., 20 -> 50 -> 100 -> 200)
- monitoring failure rate and throughput after each step

3. Control global spend with max vCPU
- `aws_batch_compute_environment.max_vcpus` is our hard safety limit
- set this from budget and required SLA

### 4.3 Practical target architecture for 1,000+ fields

A practical production baseline:
- Stage A: sharded invocations (100-200 fields per shard)
- Stage B: 50-300 concurrent workers depending on budget and SLA
- Stage C: one finalizer per shard, plus optional global aggregator

This architecture gives:
- predictable horizontal scale
- bounded failure impact
- controlled cost via concurrency caps
- repeatable reruns with full audit trail

## 5. Cost considerations

Primary cost drivers:
- AWS Batch compute (largest driver)
- S3 requests/storage
- CloudWatch logs
- network transfer

Cost controls built into this design:
- Fargate Spot (`FARGATE_SPOT`) for lower compute cost
- quality filters to avoid wasting compute on poor scenes
- run/date limits to constrain task volume
- SQS + retry policy avoids expensive full reruns
- lifecycle cleanup for intermediate artifacts

Recommended cost strategy:
1. Start with small canary windows (few fields, short date range)
2. Measure cost per processed scene
3. Tune Batch size and concurrency for best throughput/$
4. Apply retention and log sampling where acceptable

## 6. CI/CD and automation approach

### CI (pull requests)
- run unit/integration tests
- run lint and type checks
- verify package entrypoints (`agricloud`, `agricloud-aws`)
- build Docker image and run smoke command

### CD (main branch)
1. Build image and tag with commit SHA + latest
2. Push image to ECR
3. `terraform plan` and gated `terraform apply`
4. update Batch job definition image tag
5. run a canary pipeline execution
6. promote to scheduled production if quality gate passes

### Orchestration automation
Use EventBridge + Step Functions:
1. Trigger Stage A job
2. Launch/scale Stage B workers
3. Wait for queue drain and completion conditions
4. Trigger Stage C finalize
5. Publish notifications (SNS/Slack/email) with manifest and quality report

## 7. Mapping to existing code

- Stage orchestration logic: `src/agricloud/pipeline.py`
- AWS runtime entrypoints: `src/agricloud/aws_entrypoints.py`
- Raster/index computation: `src/agricloud/processing.py`
- Infra provisioning: `aws/terraform/main.tf`
- Container runtime: `docker/Dockerfile`
