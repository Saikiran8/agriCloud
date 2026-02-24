from pathlib import Path

from agricloud.pipeline import SceneMetric, write_field_summary


def test_write_field_summary_creates_both_outputs(tmp_path: Path):
    metrics = [
        SceneMetric(
            field_id="014",
            item_id="scene-1",
            acquisition_date="2025-04-01",
            evi_mean=0.34,
            evi_median=0.35,
            lswi_mean=0.12,
            lswi_median=0.11,
            valid_pixel_count=1000,
            cloud_fraction=0.08,
        )
    ]

    csv_path, json_path = write_field_summary("014", metrics, tmp_path)
    assert csv_path.exists()
    assert json_path.exists()
