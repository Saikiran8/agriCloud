from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path

import click

from agricloud.pipeline import PipelineConfig, run_pipeline


@click.command()
@click.option("--fields-dir", type=click.Path(path_type=Path), default=Path("fields_data"))
@click.option("--output-dir", type=click.Path(path_type=Path), default=Path("outputs"))
@click.option("--start-date", type=click.DateTime(formats=["%Y-%m-%d"]), default="2025-01-01")
@click.option("--end-date", type=click.DateTime(formats=["%Y-%m-%d"]), default=date.today().isoformat())
@click.option("--stac-api-url", type=str, default="https://earth-search.aws.element84.com/v1")
@click.option("--collection", type=str, default="sentinel-2-l2a")
@click.option("--max-items-per-field", type=int, default=100)
@click.option("--max-scene-cloud-cover", type=float, default=60.0)
@click.option("--min-valid-pixel-ratio", type=float, default=0.25)
@click.option("--min-scenes-per-field", type=int, default=1)
@click.option("--max-scene-failure-rate", type=float, default=0.7)
@click.option("--scene-workers", type=int, default=4)
@click.option("--dry-run", is_flag=True, default=False)
@click.option("--log-level", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"]), default="INFO")
def main(
    fields_dir: Path,
    output_dir: Path,
    start_date,
    end_date,
    stac_api_url: str,
    collection: str,
    max_items_per_field: int,
    max_scene_cloud_cover: float,
    min_valid_pixel_ratio: float,
    min_scenes_per_field: int,
    max_scene_failure_rate: float,
    scene_workers: int,
    dry_run: bool,
    log_level: str,
) -> None:
    logging.basicConfig(
        level=getattr(logging, log_level),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    logging.getLogger("botocore").setLevel(logging.WARNING)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)
    config = PipelineConfig(
        fields_dir=fields_dir,
        output_dir=output_dir,
        start_date=start_date.date(),
        end_date=end_date.date(),
        stac_api_url=stac_api_url,
        collection=collection,
        max_items_per_field=max_items_per_field,
        max_scene_cloud_cover=max_scene_cloud_cover,
        min_valid_pixel_ratio=min_valid_pixel_ratio,
        min_scenes_per_field=min_scenes_per_field,
        max_scene_failure_rate=max_scene_failure_rate,
        scene_workers=scene_workers,
        dry_run=dry_run,
    )
    manifest = run_pipeline(config)
    click.echo(json.dumps({"run_id": manifest["run_id"], "errors": manifest["errors"]}, indent=2))


if __name__ == "__main__":
    main()
