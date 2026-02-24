from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tempfile
from urllib.parse import urlparse

import numpy as np
from pyproj import Transformer
from rasterio.enums import Resampling
import rioxarray as rxr
import xarray as xr
from shapely.geometry import mapping
from shapely.ops import transform

class MissingAssetError(KeyError):
    """Raised when a required STAC asset is missing."""


@dataclass
class ProcessedIndices:
    evi: xr.DataArray
    lswi: xr.DataArray
    valid_pixel_count: int
    cloud_fraction: float


def compute_evi(nir_reflectance, red_reflectance, blue_reflectance):
    numerator = nir_reflectance - red_reflectance
    denominator = nir_reflectance + (6.0 * red_reflectance) - (7.5 * blue_reflectance) + 1.0
    with np.errstate(divide="ignore", invalid="ignore"):
        evi = 2.5 * (numerator / denominator)
    return evi


def compute_lswi(nir_reflectance, swir1_reflectance):
    denominator = nir_reflectance + swir1_reflectance
    with np.errstate(divide="ignore", invalid="ignore"):
        lswi = (nir_reflectance - swir1_reflectance) / denominator
    return lswi


_CACHE_DIR = Path(tempfile.gettempdir()) / "agricloud_s2_cache"
_CACHE_DIR.mkdir(parents=True, exist_ok=True)
_S3_CLIENT = None


def _open_band(asset_href: str) -> xr.DataArray:
    source = _materialize_asset(asset_href)
    return rxr.open_rasterio(source, masked=True).squeeze(drop=True)


def _materialize_asset(asset_href: str) -> str:
    if not asset_href.startswith("s3://"):
        return asset_href
    bucket, key = _parse_s3_uri(asset_href)
    local_path = _CACHE_DIR / bucket / key
    if local_path.exists():
        return str(local_path)
    local_path.parent.mkdir(parents=True, exist_ok=True)
    _get_s3_client().download_file(bucket, key, str(local_path))
    return str(local_path)


def _parse_s3_uri(asset_href: str) -> tuple[str, str]:
    parsed = urlparse(asset_href)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path:
        raise ValueError(f"Invalid S3 URI: {asset_href}")
    return parsed.netloc, parsed.path.lstrip("/")


def _get_s3_client():
    global _S3_CLIENT
    if _S3_CLIENT is not None:
        return _S3_CLIENT
    try:
        import boto3
        from botocore import UNSIGNED
        from botocore.config import Config
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is required for s3:// asset access. Install with: pip install boto3"
        ) from exc
    _S3_CLIENT = boto3.client("s3", config=Config(signature_version=UNSIGNED), region_name="us-west-2")
    return _S3_CLIENT


def _resolve_asset_href(item, required_name: str, aliases: tuple[str, ...]) -> str:
    all_keys = list(item.assets.keys())
    lookup = {key.lower(): key for key in all_keys}
    for key in (required_name, *aliases):
        if key in item.assets:
            return item.assets[key].href
        key_l = key.lower()
        if key_l in lookup:
            return item.assets[lookup[key_l]].href
    raise MissingAssetError(
        f"Item {item.id} missing required asset {required_name}. Available assets: {sorted(all_keys)}"
    )


def _clip_to_field(band: xr.DataArray, field) -> xr.DataArray:
    band = band.rio.write_crs(band.rio.crs or "EPSG:4326")
    if str(band.rio.crs) == field.native_crs:
        geom = field.geometry_native
    else:
        transformer = Transformer.from_crs(field.native_crs, str(band.rio.crs), always_xy=True)
        geom = transform(transformer.transform, field.geometry_native)
    return band.rio.clip([mapping(geom)], band.rio.crs, drop=True)


def process_item_for_field(item, field, cloud_mask_values: tuple[int, ...]) -> ProcessedIndices:
    blue_href = _resolve_asset_href(item, "B02", ("blue",))
    red_href = _resolve_asset_href(item, "B04", ("red",))
    nir_href = _resolve_asset_href(item, "B08", ("nir", "nir08"))
    swir1_href = _resolve_asset_href(item, "B11", ("swir16",))
    scl_href = _resolve_asset_href(item, "SCL", ("scl",))

    blue = _clip_to_field(_open_band(blue_href), field).astype("float32")
    red = _clip_to_field(_open_band(red_href), field).astype("float32")
    nir = _clip_to_field(_open_band(nir_href), field).astype("float32")
    swir1 = _clip_to_field(_open_band(swir1_href), field).astype("float32")
    scl = _clip_to_field(_open_band(scl_href), field)

    swir1 = swir1.rio.reproject_match(nir, resampling=Resampling.bilinear)
    scl = scl.rio.reproject_match(nir, resampling=Resampling.nearest)
    red = red.rio.reproject_match(nir, resampling=Resampling.bilinear)
    blue = blue.rio.reproject_match(nir, resampling=Resampling.bilinear)

    scl_mask = np.isin(scl.values, np.array(cloud_mask_values, dtype=np.int16))
    nodata_mask = np.isnan(nir.values) | np.isnan(red.values) | np.isnan(blue.values) | np.isnan(swir1.values)
    invalid = scl_mask | nodata_mask

    nir_ref = nir / 10000.0
    red_ref = red / 10000.0
    blue_ref = blue / 10000.0
    swir1_ref = swir1 / 10000.0

    evi = compute_evi(nir_ref, red_ref, blue_ref)
    lswi = compute_lswi(nir_ref, swir1_ref)

    evi = evi.where(~xr.DataArray(invalid, dims=evi.dims, coords=evi.coords))
    lswi = lswi.where(~xr.DataArray(invalid, dims=lswi.dims, coords=lswi.coords))

    total = int(invalid.size)
    valid = int((~invalid).sum())
    cloud_fraction = float(scl_mask.sum() / total) if total else 0.0

    evi = evi.rio.write_nodata(np.nan)
    lswi = lswi.rio.write_nodata(np.nan)
    return ProcessedIndices(evi=evi, lswi=lswi, valid_pixel_count=valid, cloud_fraction=cloud_fraction)
