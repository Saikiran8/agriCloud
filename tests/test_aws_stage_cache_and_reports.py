import io
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path

import agricloud.aws_entrypoints as aws_entrypoints
from agricloud.pipeline import FieldBoundary, PipelineConfig, _run_stage_c


class _FakeSQS:
    def __init__(self, messages: list[dict]):
        self._messages = messages
        self.deleted: list[str] = []

    def receive_message(self, **kwargs):  # noqa: ARG002
        if not self._messages:
            return {}
        return {"Messages": [self._messages.pop(0)]}

    def delete_message(self, QueueUrl, ReceiptHandle):  # noqa: N803, ARG002
        self.deleted.append(ReceiptHandle)


class _FakeS3:
    def __init__(self):
        self.store: dict[str, bytes] = {}

    def head_object(self, Bucket, Key):  # noqa: N803, ARG002
        if Key not in self.store:
            raise RuntimeError(f"missing key: {Key}")
        return {}

    def download_file(self, bucket, key, filename):  # noqa: ARG002
        Path(filename).parent.mkdir(parents=True, exist_ok=True)
        Path(filename).write_bytes(self.store[key])

    def get_object(self, Bucket, Key):  # noqa: N803, ARG002
        return {"Body": io.BytesIO(self.store[Key])}

    def upload_file(self, filename, bucket, key):  # noqa: ARG002
        self.store[key] = Path(filename).read_bytes()

    def put_object(self, Bucket, Key, Body):  # noqa: N803, ARG002
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode("utf-8")


def _stage_b_payload(run_root: Path) -> dict:
    return {
        "run_id": "run123",
        "run_root": str(run_root),
        "task": {
            "task_id": "014:item-1",
            "field_id": "014",
            "field_source_path": str(run_root / "014_field.geojson"),
            "item_id": "item-1",
            "acquisition_date": "2025-01-10",
            "cloud_cover": 10.0,
            "collection": "sentinel-2-l2a",
        },
        "item": {"id": "item-1", "type": "Feature", "assets": {}},
        "field": {
            "field_id": "014",
            "native_crs": "EPSG:4326",
            "geometry_wkt": "POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))",
        },
        "config": {
            "cloud_mask_values": [0, 1, 3, 8, 9, 10, 11],
            "max_scene_cloud_cover": 60.0,
            "min_valid_pixel_ratio": 0.25,
            "dry_run": False,
        },
    }


def test_stage_b_worker_uses_s3_cache_hit(monkeypatch, tmp_path: Path):
    run_root = tmp_path / "runs" / "run123"
    payload = _stage_b_payload(run_root)
    fake_s3 = _FakeS3()

    cache_prefix = "cache/stage_b_v1"
    scene_key = "2025-01-10_item-1"
    evi_key = f"{cache_prefix}/field_id=014/scenes/{scene_key}_evi.tif"
    lswi_key = f"{cache_prefix}/field_id=014/scenes/{scene_key}_lswi.tif"
    result_key = f"{cache_prefix}/field_id=014/results/{scene_key}.json"
    fake_s3.store[evi_key] = b"evi-bytes"
    fake_s3.store[lswi_key] = b"lswi-bytes"
    fake_s3.store[result_key] = json.dumps(
        {
            "task_id": "014:item-1",
            "field_id": "014",
            "item_id": "item-1",
            "acquisition_date": "2025-01-10",
            "status": "processed",
            "scene_seconds": 0.01,
            "metric": {
                "field_id": "014",
                "item_id": "item-1",
                "acquisition_date": "2025-01-10",
                "evi_mean": 0.2,
                "evi_median": 0.2,
                "lswi_mean": 0.1,
                "lswi_median": 0.1,
                "valid_pixel_count": 10,
                "cloud_fraction": 0.1,
            },
        }
    ).encode("utf-8")
    fake_sqs = _FakeSQS([{"ReceiptHandle": "r1", "Body": json.dumps(payload)}])

    def _fake_client(service_name, *args, **kwargs):  # noqa: ARG001
        if service_name == "sqs":
            return fake_sqs
        if service_name == "s3":
            return fake_s3
        raise AssertionError(service_name)

    monkeypatch.setenv("AGRICLOUD_S3_BUCKET", "bucket-1")
    monkeypatch.setenv("AGRICLOUD_S3_CACHE_PREFIX", cache_prefix)
    monkeypatch.setattr(aws_entrypoints.boto3, "client", _fake_client)

    called = {"process": 0}

    def _fail_if_called(*args, **kwargs):  # noqa: ARG001
        called["process"] += 1
        raise AssertionError("cache hit should skip compute path")

    monkeypatch.setattr(aws_entrypoints, "_process_task_worker", _fail_if_called)

    aws_entrypoints.stage_b_worker.callback(queue_url="q1", max_tasks=1, wait_seconds=0, log_level="INFO")

    assert called["process"] == 0
    assert fake_sqs.deleted == ["r1"]
    results_files = sorted((run_root / "stage_b").glob("task_results_worker-*.jsonl"))
    assert results_files
    rows = [json.loads(line) for line in results_files[0].read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    assert rows[0]["status"] == "processed"
    assert rows[0]["cache_hit"] is True
    assert (run_root / "curated" / "field_id=014" / "scenes" / f"{scene_key}_evi.tif").exists()
    assert (run_root / "curated" / "field_id=014" / "scenes" / f"{scene_key}_lswi.tif").exists()


def test_stage_b_worker_cache_miss_processes_and_uploads(monkeypatch, tmp_path: Path):
    run_root = tmp_path / "runs" / "run123"
    payload = _stage_b_payload(run_root)
    fake_s3 = _FakeS3()
    fake_sqs = _FakeSQS([{"ReceiptHandle": "r2", "Body": json.dumps(payload)}])
    cache_prefix = "cache/stage_b_v1"

    def _fake_client(service_name, *args, **kwargs):  # noqa: ARG001
        if service_name == "sqs":
            return fake_sqs
        if service_name == "s3":
            return fake_s3
        raise AssertionError(service_name)

    def _fake_process(task, item_payload, field, cfg, run_root_arg):  # noqa: ARG001
        scene_root = run_root_arg / "curated" / f"field_id={task.field_id}" / "scenes"
        scene_root.mkdir(parents=True, exist_ok=True)
        scene_key = f"{task.acquisition_date}_{task.item_id}"
        (scene_root / f"{scene_key}_evi.tif").write_bytes(b"new-evi")
        (scene_root / f"{scene_key}_lswi.tif").write_bytes(b"new-lswi")
        return {
            "task_id": task.task_id,
            "field_id": task.field_id,
            "item_id": task.item_id,
            "acquisition_date": task.acquisition_date,
            "status": "processed",
            "scene_seconds": 1.0,
            "metric": {
                "field_id": task.field_id,
                "item_id": task.item_id,
                "acquisition_date": task.acquisition_date,
                "evi_mean": 0.3,
                "evi_median": 0.3,
                "lswi_mean": 0.2,
                "lswi_median": 0.2,
                "valid_pixel_count": 100,
                "cloud_fraction": 0.1,
            },
        }

    monkeypatch.setenv("AGRICLOUD_S3_BUCKET", "bucket-1")
    monkeypatch.setenv("AGRICLOUD_S3_CACHE_PREFIX", cache_prefix)
    monkeypatch.setattr(aws_entrypoints.boto3, "client", _fake_client)
    monkeypatch.setattr(aws_entrypoints, "_process_task_worker", _fake_process)

    aws_entrypoints.stage_b_worker.callback(queue_url="q1", max_tasks=1, wait_seconds=0, log_level="INFO")

    scene_key = "2025-01-10_item-1"
    assert fake_s3.store[f"{cache_prefix}/field_id=014/scenes/{scene_key}_evi.tif"] == b"new-evi"
    assert fake_s3.store[f"{cache_prefix}/field_id=014/scenes/{scene_key}_lswi.tif"] == b"new-lswi"
    assert f"{cache_prefix}/field_id=014/results/{scene_key}.json" in fake_s3.store
    assert fake_sqs.deleted == ["r2"]


def test_stage_c_generates_manifest_quality_and_performance(tmp_path: Path):
    run_root = tmp_path / "runs" / "run123"
    run_root.mkdir(parents=True, exist_ok=True)
    field = FieldBoundary(
        field_id="014",
        source_path=tmp_path / "014_field.geojson",
        geometry_native=object(),
        geometry_wgs84=object(),
        native_crs="EPSG:4326",
    )
    cfg = PipelineConfig(
        fields_dir=tmp_path,
        output_dir=tmp_path,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
    )
    task_results = [
        {
            "task_id": "014:item-1",
            "field_id": "014",
            "item_id": "item-1",
            "acquisition_date": "2025-01-10",
            "status": "processed",
            "scene_seconds": 1.25,
            "metric": {
                "field_id": "014",
                "item_id": "item-1",
                "acquisition_date": "2025-01-10",
                "evi_mean": 0.3,
                "evi_median": 0.29,
                "lswi_mean": 0.2,
                "lswi_median": 0.19,
                "valid_pixel_count": 123,
                "cloud_fraction": 0.08,
            },
        }
    ]

    manifest = _run_stage_c(
        config=cfg,
        run_root=run_root,
        run_id="run123",
        run_started_at=datetime.now(timezone.utc),
        run_clock_start=time.perf_counter() - 1.0,
        discovered_fields_count=1,
        field_map={"014": field},
        field_issues=[],
        stage_a_errors=[],
        field_search_seconds={"014": 0.5},
        stac_initialized=True,
        task_results=task_results,
        scene_durations=[1.25],
    )

    assert manifest["run_id"] == "run123"
    assert (run_root / "run_manifest.json").exists()
    assert (run_root / "quality_report.json").exists()
    assert (run_root / "performance_report.json").exists()

    quality = json.loads((run_root / "quality_report.json").read_text(encoding="utf-8"))
    perf = json.loads((run_root / "performance_report.json").read_text(encoding="utf-8"))

    assert quality["pass"] is True
    assert perf["totals"]["fields_processed"] == 1
    assert perf["totals"]["scenes_processed"] == 1
