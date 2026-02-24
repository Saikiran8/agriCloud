from pathlib import Path
from types import SimpleNamespace

import pytest

import agricloud.processing as processing
from agricloud.processing import MissingAssetError, _materialize_asset, _parse_s3_uri, _resolve_asset_href


def _item_with_assets(asset_keys):
    assets = {key: SimpleNamespace(href=f"s3://example/{key}.tif") for key in asset_keys}
    return SimpleNamespace(id="scene-1", assets=assets)


def test_resolve_asset_href_supports_alias_and_case_insensitive_keys():
    item = _item_with_assets(["blue", "RED", "nir08", "swir16", "scl"])
    assert _resolve_asset_href(item, "B02", ("blue",)).endswith("/blue.tif")
    assert _resolve_asset_href(item, "B04", ("red",)).endswith("/RED.tif")
    assert _resolve_asset_href(item, "B08", ("nir", "nir08")).endswith("/nir08.tif")
    assert _resolve_asset_href(item, "B11", ("swir16",)).endswith("/swir16.tif")
    assert _resolve_asset_href(item, "SCL", ("scl",)).endswith("/scl.tif")


def test_resolve_asset_href_raises_for_missing_required_asset():
    item = _item_with_assets(["red", "nir"])
    with pytest.raises(MissingAssetError):
        _resolve_asset_href(item, "B02", ("blue",))


def test_parse_s3_uri():
    bucket, key = _parse_s3_uri("s3://sentinel-cogs/sentinel-s2-l2a-cogs/10/T/ET/file.tif")
    assert bucket == "sentinel-cogs"
    assert key == "sentinel-s2-l2a-cogs/10/T/ET/file.tif"


def test_materialize_asset_downloads_with_s3_client(tmp_path: Path):
    class FakeS3:
        def download_file(self, bucket, key, filename):
            Path(filename).parent.mkdir(parents=True, exist_ok=True)
            Path(filename).write_bytes(b"fake")

    old_cache = processing._CACHE_DIR
    old_client = processing._S3_CLIENT
    try:
        processing._CACHE_DIR = tmp_path
        processing._CACHE_DIR.mkdir(parents=True, exist_ok=True)
        processing._S3_CLIENT = FakeS3()

        local = _materialize_asset("s3://sentinel-cogs/sentinel-s2-l2a-cogs/fake.tif")
        assert Path(local).exists()
    finally:
        processing._CACHE_DIR = old_cache
        processing._S3_CLIENT = old_client
