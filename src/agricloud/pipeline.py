from __future__ import annotations

import json
import logging
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
import time

import geopandas as gpd
import numpy as np
import pandas as pd
from pystac import Item as StacItem
from pystac_client import Client
from shapely.geometry import mapping
from shapely.geometry.base import BaseGeometry

from agricloud.processing import MissingAssetError, process_item_for_field

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PipelineConfig:
    fields_dir: Path
    output_dir: Path
    start_date: date
    end_date: date
    stac_api_url: str = "https://earth-search.aws.element84.com/v1"
    collection: str = "sentinel-2-l2a"
    max_items_per_field: int = 100
    cloud_mask_values: tuple[int, ...] = (0, 1, 3, 8, 9, 10, 11)
    max_scene_cloud_cover: float = 60.0
    min_valid_pixel_ratio: float = 0.25
    min_scenes_per_field: int = 1
    max_scene_failure_rate: float = 0.7
    scene_workers: int = 4
    dry_run: bool = False


@dataclass(frozen=True)
class FieldBoundary:
    field_id: str
    source_path: Path
    geometry_native: BaseGeometry
    geometry_wgs84: BaseGeometry
    native_crs: str


@dataclass
class SceneMetric:
    field_id: str
    item_id: str
    acquisition_date: str
    evi_mean: float
    evi_median: float
    lswi_mean: float
    lswi_median: float
    valid_pixel_count: int
    cloud_fraction: float


@dataclass(frozen=True)
class SceneTask:
    task_id: str
    field_id: str
    field_source_path: str
    item_id: str
    acquisition_date: str
    cloud_cover: float | None
    collection: str


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def discover_fields(fields_dir: Path) -> list[FieldBoundary]:
    fields: list[FieldBoundary] = []
    for path in sorted(fields_dir.glob("*_field.geojson")):
        gdf = gpd.read_file(path)
        if gdf.empty:
            continue
        if gdf.crs is None:
            raise ValueError(f"Missing CRS in field file: {path}")
        geom_native = gdf.geometry.iloc[0]
        geom_wgs84 = gdf.to_crs(epsg=4326).geometry.iloc[0]
        field_id = path.stem.split("_")[0]
        fields.append(
            FieldBoundary(
                field_id=field_id,
                source_path=path,
                geometry_native=geom_native,
                geometry_wgs84=geom_wgs84,
                native_crs=str(gdf.crs),
            )
        )
    return fields


def _validate_fields(fields: list[FieldBoundary]) -> tuple[list[FieldBoundary], list[dict]]:
    seen_ids: set[str] = set()
    valid: list[FieldBoundary] = []
    issues: list[dict] = []
    for field in fields:
        geom = field.geometry_native
        if field.field_id in seen_ids:
            issues.append({"field_id": field.field_id, "issue": "duplicate_field_id"})
            continue
        seen_ids.add(field.field_id)
        if geom.is_empty:
            issues.append({"field_id": field.field_id, "issue": "empty_geometry"})
            continue
        if not geom.is_valid:
            issues.append({"field_id": field.field_id, "issue": "invalid_geometry"})
            continue
        if float(geom.area) <= 0:
            issues.append({"field_id": field.field_id, "issue": "non_positive_area"})
            continue
        valid.append(field)
    return valid, issues


def search_sentinel_items(
    *,
    stac_client: Client,
    collection: str,
    geometry_wgs84,
    start_date: date,
    end_date: date,
    max_items: int,
    max_scene_cloud_cover: float,
) -> list:
    search = stac_client.search(
        collections=[collection],
        intersects=mapping(geometry_wgs84),
        datetime=f"{start_date.isoformat()}/{end_date.isoformat()}",
        query={"eo:cloud_cover": {"lt": max_scene_cloud_cover}},
    )
    return list(search.items())[:max_items]


def open_stac_client(stac_api_url: str, max_attempts: int = 3, base_delay_seconds: float = 1.0) -> Client:
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return Client.open(stac_api_url)
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt == max_attempts:
                break
            delay = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning(
                "STAC client init failed (attempt %s/%s). Retrying in %.1fs: %s",
                attempt,
                max_attempts,
                delay,
                exc,
            )
            time.sleep(delay)
    raise RuntimeError(f"Could not initialize STAC client for {stac_api_url}") from last_exc


def search_sentinel_items_with_retry(
    *,
    stac_client: Client,
    collection: str,
    geometry_wgs84,
    start_date: date,
    end_date: date,
    max_items: int,
    max_scene_cloud_cover: float,
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
) -> list:
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return search_sentinel_items(
                stac_client=stac_client,
                collection=collection,
                geometry_wgs84=geometry_wgs84,
                start_date=start_date,
                end_date=end_date,
                max_items=max_items,
                max_scene_cloud_cover=max_scene_cloud_cover,
            )
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt == max_attempts:
                break
            delay = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning(
                "STAC search failed (attempt %s/%s). Retrying in %.1fs: %s",
                attempt,
                max_attempts,
                delay,
                exc,
            )
            time.sleep(delay)
    raise RuntimeError("STAC search failed after retries") from last_exc


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    ensure_dir(path.parent)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


def _safe_mean(arr) -> float:
    finite = np.isfinite(arr)
    if not finite.any():
        return float("nan")
    return float(np.mean(arr[finite]))


def _safe_median(arr) -> float:
    finite = np.isfinite(arr)
    if not finite.any():
        return float("nan")
    return float(np.median(arr[finite]))


def write_geotiff(data, path: Path) -> None:
    ensure_dir(path.parent)
    data.rio.to_raster(path, compress="LZW", tiled=True, BIGTIFF="IF_SAFER")


def write_field_summary(field_id: str, metrics: list[SceneMetric], summary_dir: Path) -> tuple[Path, Path]:
    ensure_dir(summary_dir)
    rows = [asdict(metric) for metric in metrics]
    df = pd.DataFrame(
        rows,
        columns=[
            "field_id",
            "item_id",
            "acquisition_date",
            "evi_mean",
            "evi_median",
            "lswi_mean",
            "lswi_median",
            "valid_pixel_count",
            "cloud_fraction",
        ],
    )
    csv_path = summary_dir / f"summary_{field_id}.csv"
    json_path = summary_dir / f"summary_{field_id}.json"
    df.to_csv(csv_path, index=False)
    with json_path.open("w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2)
    return csv_path, json_path


def write_run_manifest(output_dir: Path, manifest: dict) -> Path:
    ensure_dir(output_dir)
    path = output_dir / "run_manifest.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    return path


def write_quality_report(output_dir: Path, report: dict) -> Path:
    ensure_dir(output_dir)
    path = output_dir / "quality_report.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    return path


def write_performance_report(output_dir: Path, report: dict) -> Path:
    ensure_dir(output_dir)
    path = output_dir / "performance_report.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    return path


def _run_stage_a(
    config: PipelineConfig,
    run_root: Path,
) -> tuple[
    int,
    dict[str, FieldBoundary],
    list[SceneTask],
    dict[str, dict],
    list[dict],
    list[dict],
    dict[str, float],
    bool,
]:
    stage_start = time.perf_counter()
    stage_root = run_root / "stage_a"
    ensure_dir(stage_root)

    discovered_fields = discover_fields(config.fields_dir)
    logger.info("Discovered %s fields in %s", len(discovered_fields), config.fields_dir)
    fields, field_issues = _validate_fields(discovered_fields)
    if field_issues:
        logger.warning("Field QA rejected %s fields", len(field_issues))

    field_map = {field.field_id: field for field in fields}
    runtime_items: dict[str, dict] = {}
    stage_errors: list[dict] = []
    field_search_seconds: dict[str, float] = {}
    tasks: list[SceneTask] = []
    stac_initialized = True

    try:
        stac_client = open_stac_client(config.stac_api_url)
    except Exception as exc:  # noqa: BLE001
        stac_initialized = False
        stage_errors.append({"field_id": "*", "error": f"stac_init_failed:{exc}"})
        stac_client = None

    if stac_client is not None:
        for field in fields:
            try:
                search_start = time.perf_counter()
                items = search_sentinel_items_with_retry(
                    stac_client=stac_client,
                    collection=config.collection,
                    geometry_wgs84=field.geometry_wgs84,
                    start_date=config.start_date,
                    end_date=config.end_date,
                    max_items=config.max_items_per_field,
                    max_scene_cloud_cover=config.max_scene_cloud_cover,
                )
                field_search_seconds[field.field_id] = time.perf_counter() - search_start
                for item in items:
                    acq_date = item.datetime.date().isoformat() if item.datetime else "unknown-date"
                    task = SceneTask(
                        task_id=f"{field.field_id}:{item.id}",
                        field_id=field.field_id,
                        field_source_path=str(field.source_path),
                        item_id=item.id,
                        acquisition_date=acq_date,
                        cloud_cover=(
                            float(item.properties.get("eo:cloud_cover"))
                            if item.properties.get("eo:cloud_cover") is not None
                            else None
                        ),
                        collection=config.collection,
                    )
                    tasks.append(task)
                    runtime_items[task.task_id] = item.to_dict()
            except Exception as exc:  # noqa: BLE001
                stage_errors.append({"field_id": field.field_id, "error": str(exc)})

    _write_jsonl(stage_root / "candidate_tasks.jsonl", [asdict(t) for t in tasks])
    with (stage_root / "field_issues.json").open("w", encoding="utf-8") as f:
        json.dump(field_issues, f, indent=2)
    with (stage_root / "stage_errors.json").open("w", encoding="utf-8") as f:
        json.dump(stage_errors, f, indent=2)
    with (stage_root / "stage_metrics.json").open("w", encoding="utf-8") as f:
        json.dump(
            {
                "fields_discovered": len(discovered_fields),
                "fields_eligible": len(fields),
                "tasks_generated": len(tasks),
                "stage_seconds": time.perf_counter() - stage_start,
                "stac_initialized": stac_initialized,
            },
            f,
            indent=2,
        )
    return (
        len(discovered_fields),
        field_map,
        tasks,
        runtime_items,
        field_issues,
        stage_errors,
        field_search_seconds,
        stac_initialized,
    )


def _process_task_worker(
    task: SceneTask,
    item_payload: dict | None,
    field: FieldBoundary,
    config: PipelineConfig,
    run_root: Path,
) -> dict:
    scene_root = run_root / "curated" / f"field_id={field.field_id}" / "scenes"
    ensure_dir(scene_root)
    scene_key = f"{task.acquisition_date}_{task.item_id}"

    if task.cloud_cover is not None and float(task.cloud_cover) > config.max_scene_cloud_cover:
        return {"task_id": task.task_id, "field_id": field.field_id, "status": "low_quality", "reason": "cloud_cover"}
    if config.dry_run:
        return {"task_id": task.task_id, "field_id": field.field_id, "status": "dry_run"}

    scene_start = time.perf_counter()
    try:
        if item_payload is None:
            return {
                "task_id": task.task_id,
                "field_id": field.field_id,
                "item_id": task.item_id,
                "acquisition_date": task.acquisition_date,
                "status": "failed",
                "error": "missing_runtime_item",
            }
        item = StacItem.from_dict(item_payload)
        result = process_item_for_field(item=item, field=field, cloud_mask_values=config.cloud_mask_values)
        total_pixels = int(result.evi.values.size)
        valid_ratio = float(result.valid_pixel_count / total_pixels) if total_pixels else 0.0
        if valid_ratio < config.min_valid_pixel_ratio:
            return {
                "task_id": task.task_id,
                "field_id": field.field_id,
                "item_id": task.item_id,
                "acquisition_date": task.acquisition_date,
                "status": "low_quality",
                "reason": "valid_ratio",
                "valid_ratio": valid_ratio,
            }

        evi_path = scene_root / f"{scene_key}_evi.tif"
        lswi_path = scene_root / f"{scene_key}_lswi.tif"
        write_geotiff(result.evi, evi_path)
        write_geotiff(result.lswi, lswi_path)
        metric = SceneMetric(
            field_id=field.field_id,
            item_id=task.item_id,
            acquisition_date=task.acquisition_date,
            evi_mean=_safe_mean(result.evi.values),
            evi_median=_safe_median(result.evi.values),
            lswi_mean=_safe_mean(result.lswi.values),
            lswi_median=_safe_median(result.lswi.values),
            valid_pixel_count=result.valid_pixel_count,
            cloud_fraction=result.cloud_fraction,
        )
        return {
            "task_id": task.task_id,
            "field_id": field.field_id,
            "item_id": task.item_id,
            "acquisition_date": task.acquisition_date,
            "status": "processed",
            "scene_seconds": time.perf_counter() - scene_start,
            "metric": asdict(metric),
        }
    except MissingAssetError as exc:
        return {
            "task_id": task.task_id,
            "field_id": field.field_id,
            "item_id": task.item_id,
            "acquisition_date": task.acquisition_date,
            "status": "failed",
            "error": str(exc),
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "task_id": task.task_id,
            "field_id": field.field_id,
            "item_id": task.item_id,
            "acquisition_date": task.acquisition_date,
            "status": "failed",
            "error": str(exc),
        }


def _run_stage_b(
    config: PipelineConfig,
    run_root: Path,
    field_map: dict[str, FieldBoundary],
    tasks: list[SceneTask],
    runtime_items: dict[str, dict],
) -> tuple[list[dict], list[float]]:
    stage_root = run_root / "stage_b"
    ensure_dir(stage_root)
    if not tasks:
        _write_jsonl(stage_root / "task_results.jsonl", [])
        return [], []

    # Preserve task granularity (field_id+item_id) but schedule in item_id order
    # for better scene-asset locality in cache and reduced repeated I/O.
    ordered_tasks = sorted(tasks, key=lambda t: (t.item_id, t.field_id, t.acquisition_date))
    worker_count = max(1, min(config.scene_workers, len(ordered_tasks)))
    results: list[dict] = []
    scene_durations: list[float] = []
    with ProcessPoolExecutor(max_workers=worker_count) as executor:
        future_to_task: dict = {}
        for task in ordered_tasks:
            if task.field_id not in field_map:
                results.append(
                    {
                        "task_id": task.task_id,
                        "field_id": task.field_id,
                        "item_id": task.item_id,
                        "acquisition_date": task.acquisition_date,
                        "status": "failed",
                        "error": "field_not_available",
                    }
                )
                continue
            logger.info(
                "Stage B submit: field_id=%s item_id=%s task_id=%s",
                task.field_id,
                task.item_id,
                task.task_id,
            )
            future = executor.submit(
                _process_task_worker,
                task,
                runtime_items.get(task.task_id),
                field_map[task.field_id],
                config,
                run_root,
            )
            future_to_task[future] = task

        for future in as_completed(future_to_task):
            task = future_to_task[future]
            outcome = future.result()
            results.append(outcome)
            logger.info(
                "Stage B done: field_id=%s item_id=%s task_id=%s status=%s",
                task.field_id,
                task.item_id,
                task.task_id,
                outcome.get("status", "unknown"),
            )
            if outcome.get("status") == "processed":
                scene_durations.append(float(outcome.get("scene_seconds", 0.0)))
    _write_jsonl(stage_root / "task_results.jsonl", results)
    return results, scene_durations


def _run_stage_c(
    config: PipelineConfig,
    run_root: Path,
    run_id: str,
    run_started_at: datetime,
    run_clock_start: float,
    discovered_fields_count: int,
    field_map: dict[str, FieldBoundary],
    field_issues: list[dict],
    stage_a_errors: list[dict],
    field_search_seconds: dict[str, float],
    stac_initialized: bool,
    task_results: list[dict],
    scene_durations: list[float],
) -> dict:
    per_field_results: dict[str, list[dict]] = {}
    for row in task_results:
        per_field_results.setdefault(row["field_id"], []).append(row)

    manifest: dict = {
        "run_id": run_id,
        "run_started_at_utc": run_started_at.isoformat(),
        "config": asdict(config),
        "fields_total": discovered_fields_count,
        "fields_eligible": len(field_map),
        "field_results": [],
        "errors": [],
    }
    manifest["config"]["fields_dir"] = str(config.fields_dir)
    manifest["config"]["output_dir"] = str(config.output_dir)
    manifest["config"]["start_date"] = config.start_date.isoformat()
    manifest["config"]["end_date"] = config.end_date.isoformat()
    manifest["errors"].extend(stage_a_errors)

    quality_report: dict = {
        "run_id": run_id,
        "thresholds": {
            "max_scene_cloud_cover": config.max_scene_cloud_cover,
            "min_valid_pixel_ratio": config.min_valid_pixel_ratio,
            "min_scenes_per_field": config.min_scenes_per_field,
            "max_scene_failure_rate": config.max_scene_failure_rate,
        },
        "input_quality": {
            "fields_discovered": discovered_fields_count,
            "fields_eligible": len(field_map),
            "fields_rejected": len(field_issues),
            "field_issues": field_issues,
        },
        "processing_quality": {"fields_failed_gate": [], "fields_passed_gate": []},
    }

    total_scenes_found = 0
    total_scenes_processed = 0
    total_scenes_failed = 0
    total_scenes_low_quality = 0
    performance_fields: list[dict] = []

    for field_id, field in field_map.items():
        rows = per_field_results.get(field_id, [])
        metrics = [
            SceneMetric(**row["metric"])
            for row in rows
            if row.get("status") == "processed" and row.get("metric") is not None
        ]
        metrics.sort(key=lambda m: (m.acquisition_date, m.item_id))
        summary_root = run_root / "curated" / f"field_id={field_id}" / "summary"
        csv_path, json_path = write_field_summary(field_id, metrics, summary_root)

        scenes_found = len(rows)
        scenes_processed = len([r for r in rows if r.get("status") == "processed"])
        scenes_failed = len([r for r in rows if r.get("status") == "failed"])
        scenes_low_quality = len([r for r in rows if r.get("status") == "low_quality"])
        failure_rate = float(scenes_failed / scenes_found) if scenes_found else 1.0

        gate_reasons: list[str] = []
        if scenes_processed < config.min_scenes_per_field:
            gate_reasons.append("min_scenes_per_field")
        if failure_rate > config.max_scene_failure_rate:
            gate_reasons.append("max_scene_failure_rate")
        field_gate_pass = len(gate_reasons) == 0

        if not field_gate_pass:
            quality_report["processing_quality"]["fields_failed_gate"].append(
                {
                    "field_id": field_id,
                    "reasons": gate_reasons,
                    "scenes_found": scenes_found,
                    "scenes_processed": scenes_processed,
                    "scenes_failed": scenes_failed,
                    "scenes_low_quality": scenes_low_quality,
                    "failure_rate": failure_rate,
                }
            )
            manifest["errors"].append({"field_id": field_id, "error": f"quality_gate_failed:{','.join(gate_reasons)}"})
        else:
            quality_report["processing_quality"]["fields_passed_gate"].append(field_id)

        manifest["field_results"].append(
            {
                "field_id": field_id,
                "scenes_found": scenes_found,
                "scenes_processed": scenes_processed,
                "scenes_failed": scenes_failed,
                "scenes_low_quality": scenes_low_quality,
                "failure_rate": failure_rate,
                "quality_gate_pass": field_gate_pass,
                "summary_csv": str(csv_path),
                "summary_json": str(json_path),
            }
        )

        total_scenes_found += scenes_found
        total_scenes_processed += scenes_processed
        total_scenes_failed += scenes_failed
        total_scenes_low_quality += scenes_low_quality
        scene_seconds = [float(r.get("scene_seconds", 0.0)) for r in rows if r.get("status") == "processed"]
        performance_fields.append(
            {
                "field_id": field_id,
                "search_seconds": float(field_search_seconds.get(field_id, 0.0)),
                "scenes_found": scenes_found,
                "scenes_processed": scenes_processed,
                "scenes_failed": scenes_failed,
                "scenes_low_quality": scenes_low_quality,
                "failure_rate": failure_rate,
                "avg_scene_seconds": float(np.mean(scene_seconds)) if scene_seconds else 0.0,
            }
        )

    quality_report["pass"] = (
        stac_initialized
        and len(quality_report["input_quality"]["field_issues"]) == 0
        and len(quality_report["processing_quality"]["fields_failed_gate"]) == 0
    )

    run_seconds = time.perf_counter() - run_clock_start
    manifest["run_finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    performance_report = {
        "run_id": run_id,
        "run_seconds": run_seconds,
        "run_minutes": run_seconds / 60.0,
        "stac_initialized": stac_initialized,
        "totals": {
            "fields_discovered": discovered_fields_count,
            "fields_eligible": len(field_map),
            "fields_processed": len(performance_fields),
            "scenes_found": total_scenes_found,
            "scenes_processed": total_scenes_processed,
            "scenes_failed": total_scenes_failed,
            "scenes_low_quality": total_scenes_low_quality,
        },
        "throughput": {
            "fields_per_minute": (len(performance_fields) / (run_seconds / 60.0)) if run_seconds else 0.0,
            "scenes_processed_per_minute": (total_scenes_processed / (run_seconds / 60.0))
            if run_seconds
            else 0.0,
        },
        "scene_processing_seconds": {
            "avg": float(np.mean(scene_durations)) if scene_durations else 0.0,
            "p50": float(np.percentile(scene_durations, 50)) if scene_durations else 0.0,
            "p95": float(np.percentile(scene_durations, 95)) if scene_durations else 0.0,
            "max": float(np.max(scene_durations)) if scene_durations else 0.0,
        },
        "fields": performance_fields,
    }

    write_run_manifest(run_root, manifest)
    write_quality_report(run_root, quality_report)
    write_performance_report(run_root, performance_report)
    return manifest


def run_pipeline(config: PipelineConfig) -> dict:
    run_clock_start = time.perf_counter()
    run_started_at = datetime.now(timezone.utc)
    run_id = run_started_at.strftime("%Y%m%dT%H%M%SZ")
    run_root = config.output_dir / "runs" / run_id
    ensure_dir(run_root)

    # Stage A: field -> candidate scenes (metadata plane)
    (
        discovered_fields_count,
        field_map,
        tasks,
        runtime_items,
        field_issues,
        stage_a_errors,
        field_search_seconds,
        stac_initialized,
    ) = _run_stage_a(config, run_root)

    if not config.dry_run:
        tasks = [t for t in tasks if t.task_id in runtime_items]

    # Stage B: field+scene processing (compute plane)
    task_results, scene_durations = _run_stage_b(config, run_root, field_map, tasks, runtime_items)

    # Stage C: field summaries/reports (serving plane)
    manifest = _run_stage_c(
        config=config,
        run_root=run_root,
        run_id=run_id,
        run_started_at=run_started_at,
        run_clock_start=run_clock_start,
        discovered_fields_count=discovered_fields_count,
        field_map=field_map,
        field_issues=field_issues,
        stage_a_errors=stage_a_errors,
        field_search_seconds=field_search_seconds,
        stac_initialized=stac_initialized,
        task_results=task_results,
        scene_durations=scene_durations,
    )
    logger.info("Run finished. Manifest: %s", run_root / "run_manifest.json")
    logger.info("Quality report: %s", run_root / "quality_report.json")
    logger.info("Performance report: %s", run_root / "performance_report.json")
    return manifest
