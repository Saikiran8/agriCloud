from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import boto3
import click
import geopandas as gpd
from shapely import wkt

from agricloud.pipeline import (
    FieldBoundary,
    PipelineConfig,
    SceneTask,
    _process_task_worker,
    _run_stage_a,
    _run_stage_c,
    ensure_dir,
)


def _configure_logging(log_level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, log_level),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    logging.getLogger("botocore").setLevel(logging.WARNING)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)


def _send_sqs_batch(queue_url: str, payloads: list[dict]) -> None:
    sqs = boto3.client("sqs")
    for i in range(0, len(payloads), 10):
        chunk = payloads[i : i + 10]
        entries = [{"Id": str(idx), "MessageBody": json.dumps(msg)} for idx, msg in enumerate(chunk)]
        sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)


def _append_jsonl(path: Path, row: dict) -> None:
    ensure_dir(path.parent)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")


def _scene_cache_paths(task: SceneTask) -> tuple[str, str, str]:
    scene_key = f"{task.acquisition_date}_{task.item_id}"
    evi_rel = f"field_id={task.field_id}/scenes/{scene_key}_evi.tif"
    lswi_rel = f"field_id={task.field_id}/scenes/{scene_key}_lswi.tif"
    result_rel = f"field_id={task.field_id}/results/{scene_key}.json"
    return evi_rel, lswi_rel, result_rel


def _s3_join(prefix: str, suffix: str) -> str:
    p = prefix.strip("/")
    s = suffix.strip("/")
    return f"{p}/{s}" if p else s


def _s3_exists(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:  # noqa: BLE001
        return False


def _try_load_cached_result(
    *,
    s3,
    bucket: str,
    cache_prefix: str,
    run_root: Path,
    task: SceneTask,
) -> dict | None:
    evi_rel, lswi_rel, result_rel = _scene_cache_paths(task)
    evi_key = _s3_join(cache_prefix, evi_rel)
    lswi_key = _s3_join(cache_prefix, lswi_rel)
    result_key = _s3_join(cache_prefix, result_rel)

    if not (_s3_exists(s3, bucket, evi_key) and _s3_exists(s3, bucket, lswi_key) and _s3_exists(s3, bucket, result_key)):
        return None

    scene_root = run_root / "curated" / f"field_id={task.field_id}" / "scenes"
    ensure_dir(scene_root)
    scene_key = f"{task.acquisition_date}_{task.item_id}"
    evi_local = scene_root / f"{scene_key}_evi.tif"
    lswi_local = scene_root / f"{scene_key}_lswi.tif"
    s3.download_file(bucket, evi_key, str(evi_local))
    s3.download_file(bucket, lswi_key, str(lswi_local))

    obj = s3.get_object(Bucket=bucket, Key=result_key)
    payload = json.loads(obj["Body"].read().decode("utf-8"))
    if not isinstance(payload, dict):
        return None
    payload["cache_hit"] = True
    payload.setdefault("task_id", task.task_id)
    payload.setdefault("field_id", task.field_id)
    payload.setdefault("item_id", task.item_id)
    payload.setdefault("acquisition_date", task.acquisition_date)
    payload["status"] = "processed"
    return payload


def _save_cached_result(
    *,
    s3,
    bucket: str,
    cache_prefix: str,
    run_root: Path,
    task: SceneTask,
    outcome: dict,
) -> None:
    if outcome.get("status") != "processed":
        return

    evi_rel, lswi_rel, result_rel = _scene_cache_paths(task)
    evi_key = _s3_join(cache_prefix, evi_rel)
    lswi_key = _s3_join(cache_prefix, lswi_rel)
    result_key = _s3_join(cache_prefix, result_rel)

    scene_root = run_root / "curated" / f"field_id={task.field_id}" / "scenes"
    scene_key = f"{task.acquisition_date}_{task.item_id}"
    evi_local = scene_root / f"{scene_key}_evi.tif"
    lswi_local = scene_root / f"{scene_key}_lswi.tif"
    if not (evi_local.exists() and lswi_local.exists()):
        return

    s3.upload_file(str(evi_local), bucket, evi_key)
    s3.upload_file(str(lswi_local), bucket, lswi_key)
    s3.put_object(Bucket=bucket, Key=result_key, Body=json.dumps(outcome).encode("utf-8"))


@click.group(name="agricloud-aws")
def aws_main() -> None:
    """AWS runtime entrypoints for Stage A/B/C."""


@aws_main.command("stage-a-enqueue")
@click.option("--fields-dir", type=click.Path(path_type=Path), required=True)
@click.option("--output-dir", type=click.Path(path_type=Path), required=True)
@click.option("--start-date", type=click.DateTime(formats=["%Y-%m-%d"]), required=True)
@click.option("--end-date", type=click.DateTime(formats=["%Y-%m-%d"]), required=True)
@click.option("--queue-url", type=str, required=True)
@click.option("--stac-api-url", type=str, default="https://earth-search.aws.element84.com/v1")
@click.option("--collection", type=str, default="sentinel-2-l2a")
@click.option("--max-items-per-field", type=int, default=100)
@click.option("--max-scene-cloud-cover", type=float, default=60.0)
@click.option("--run-id", type=str, default="")
@click.option("--log-level", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"]), default="INFO")
def stage_a_enqueue(
    fields_dir: Path,
    output_dir: Path,
    start_date,
    end_date,
    queue_url: str,
    stac_api_url: str,
    collection: str,
    max_items_per_field: int,
    max_scene_cloud_cover: float,
    run_id: str,
    log_level: str,
) -> None:
    _configure_logging(log_level)
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_root = output_dir / "runs" / run_id
    ensure_dir(run_root)

    cfg = PipelineConfig(
        fields_dir=fields_dir,
        output_dir=output_dir,
        start_date=start_date.date(),
        end_date=end_date.date(),
        stac_api_url=stac_api_url,
        collection=collection,
        max_items_per_field=max_items_per_field,
        max_scene_cloud_cover=max_scene_cloud_cover,
    )

    (
        discovered_fields_count,
        field_map,
        tasks,
        runtime_items,
        field_issues,
        stage_errors,
        _field_search_seconds,
        stac_initialized,
    ) = _run_stage_a(cfg, run_root)

    payloads = []
    for task in tasks:
        field = field_map.get(task.field_id)
        if field is None:
            continue
        item_payload = runtime_items.get(task.task_id)
        if item_payload is None:
            continue
        payloads.append(
            {
                "run_id": run_id,
                "run_root": str(run_root),
                "task": asdict(task),
                "item": item_payload,
                "field": {
                    "field_id": field.field_id,
                    "native_crs": field.native_crs,
                    "geometry_wkt": field.geometry_native.wkt,
                },
                "config": {
                    "cloud_mask_values": list(cfg.cloud_mask_values),
                    "max_scene_cloud_cover": cfg.max_scene_cloud_cover,
                    "min_valid_pixel_ratio": cfg.min_valid_pixel_ratio,
                    "dry_run": cfg.dry_run,
                },
            }
        )

    if payloads:
        _send_sqs_batch(queue_url, payloads)

    report = {
        "run_id": run_id,
        "queue_url": queue_url,
        "fields_discovered": discovered_fields_count,
        "fields_eligible": len(field_map),
        "tasks_generated": len(tasks),
        "tasks_enqueued": len(payloads),
        "stac_initialized": stac_initialized,
        "field_issues": field_issues,
        "stage_errors": stage_errors,
    }
    with (run_root / "stage_a" / "enqueue_report.json").open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    click.echo(json.dumps(report, indent=2))


@aws_main.command("stage-b-worker")
@click.option("--queue-url", type=str, required=True)
@click.option("--max-tasks", type=int, default=100)
@click.option("--wait-seconds", type=int, default=20)
@click.option("--log-level", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"]), default="INFO")
def stage_b_worker(queue_url: str, max_tasks: int, wait_seconds: int, log_level: str) -> None:
    _configure_logging(log_level)
    sqs = boto3.client("sqs")
    s3_bucket = os.getenv("AGRICLOUD_S3_BUCKET", "").strip()
    s3_cache_prefix = os.getenv("AGRICLOUD_S3_CACHE_PREFIX", "cache/stage_b_v1").strip()
    s3 = boto3.client("s3") if s3_bucket else None
    processed = 0
    worker_id = str(os.getpid())

    while processed < max_tasks:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=wait_seconds,
            VisibilityTimeout=1800,
        )
        messages = resp.get("Messages", [])
        if not messages:
            break
        msg = messages[0]
        receipt_handle = msg["ReceiptHandle"]
        payload = json.loads(msg["Body"])

        run_root = Path(payload["run_root"])
        task = SceneTask(**payload["task"])
        field = FieldBoundary(
            field_id=payload["field"]["field_id"],
            source_path=Path(payload["task"]["field_source_path"]),
            geometry_native=wkt.loads(payload["field"]["geometry_wkt"]),
            geometry_wgs84=wkt.loads(payload["field"]["geometry_wkt"]),
            native_crs=payload["field"]["native_crs"],
        )
        cfg = PipelineConfig(
            fields_dir=Path("."),
            output_dir=run_root.parent.parent,
            start_date=datetime.now(timezone.utc).date(),
            end_date=datetime.now(timezone.utc).date(),
            cloud_mask_values=tuple(payload["config"]["cloud_mask_values"]),
            max_scene_cloud_cover=float(payload["config"]["max_scene_cloud_cover"]),
            min_valid_pixel_ratio=float(payload["config"]["min_valid_pixel_ratio"]),
            dry_run=bool(payload["config"]["dry_run"]),
        )

        outcome: dict | None = None
        if s3 is not None:
            try:
                outcome = _try_load_cached_result(
                    s3=s3,
                    bucket=s3_bucket,
                    cache_prefix=s3_cache_prefix,
                    run_root=run_root,
                    task=task,
                )
            except Exception as exc:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    "S3 cache lookup failed for field_id=%s item_id=%s: %s",
                    task.field_id,
                    task.item_id,
                    exc,
                )

        if outcome is None:
            logging.getLogger(__name__).info("S3 cache miss: field_id=%s item_id=%s", task.field_id, task.item_id)
            outcome = _process_task_worker(task, payload["item"], field, cfg, run_root)
            if s3 is not None:
                try:
                    _save_cached_result(
                        s3=s3,
                        bucket=s3_bucket,
                        cache_prefix=s3_cache_prefix,
                        run_root=run_root,
                        task=task,
                        outcome=outcome,
                    )
                except Exception as exc:  # noqa: BLE001
                    logging.getLogger(__name__).warning(
                        "S3 cache store failed for field_id=%s item_id=%s: %s",
                        task.field_id,
                        task.item_id,
                        exc,
                    )
        else:
            logging.getLogger(__name__).info("S3 cache hit: field_id=%s item_id=%s", task.field_id, task.item_id)

        _append_jsonl(run_root / "stage_b" / f"task_results_worker-{worker_id}.jsonl", outcome)
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
        processed += 1

    click.echo(json.dumps({"processed_messages": processed, "queue_url": queue_url}, indent=2))


@aws_main.command("stage-c-finalize")
@click.option("--fields-dir", type=click.Path(path_type=Path), required=True)
@click.option("--output-dir", type=click.Path(path_type=Path), required=True)
@click.option("--run-id", type=str, required=True)
@click.option("--start-date", type=click.DateTime(formats=["%Y-%m-%d"]), required=True)
@click.option("--end-date", type=click.DateTime(formats=["%Y-%m-%d"]), required=True)
@click.option("--log-level", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"]), default="INFO")
def stage_c_finalize(
    fields_dir: Path,
    output_dir: Path,
    run_id: str,
    start_date,
    end_date,
    log_level: str,
) -> None:
    _configure_logging(log_level)
    run_root = output_dir / "runs" / run_id
    stage_b = run_root / "stage_b"
    task_files = sorted(stage_b.glob("task_results*.jsonl"))
    task_results: list[dict] = []
    for fp in task_files:
        with fp.open("r", encoding="utf-8") as f:
            for line in f:
                task_results.append(json.loads(line))

    gdf_fields = {}
    for path in sorted(fields_dir.glob("*_field.geojson")):
        gdf = gpd.read_file(path)
        if gdf.empty or gdf.crs is None:
            continue
        field_id = path.stem.split("_")[0]
        gdf_fields[field_id] = FieldBoundary(
            field_id=field_id,
            source_path=path,
            geometry_native=gdf.geometry.iloc[0],
            geometry_wgs84=gdf.to_crs(epsg=4326).geometry.iloc[0],
            native_crs=str(gdf.crs),
        )

    cfg = PipelineConfig(
        fields_dir=fields_dir,
        output_dir=output_dir,
        start_date=start_date.date(),
        end_date=end_date.date(),
    )

    field_issues_path = run_root / "stage_a" / "field_issues.json"
    stage_errors_path = run_root / "stage_a" / "stage_errors.json"
    field_issues = json.loads(field_issues_path.read_text(encoding="utf-8")) if field_issues_path.exists() else []
    stage_a_errors = json.loads(stage_errors_path.read_text(encoding="utf-8")) if stage_errors_path.exists() else []

    manifest = _run_stage_c(
        config=cfg,
        run_root=run_root,
        run_id=run_id,
        run_started_at=datetime.now(timezone.utc),
        run_clock_start=time.perf_counter(),
        discovered_fields_count=len(gdf_fields) + len(field_issues),
        field_map=gdf_fields,
        field_issues=field_issues,
        stage_a_errors=stage_a_errors,
        field_search_seconds={},
        stac_initialized=True,
        task_results=task_results,
        scene_durations=[float(r.get("scene_seconds", 0.0)) for r in task_results if r.get("status") == "processed"],
    )
    click.echo(json.dumps({"run_id": manifest["run_id"], "errors": manifest["errors"]}, indent=2))
