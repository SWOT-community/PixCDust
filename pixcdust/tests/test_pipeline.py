#
# Copyright (C) 2024 Centre National d'Etudes Spatiales (CNES)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from pathlib import Path
from typing import IO

import click
import geopandas as gpd
import pytest
from click.testing import CliRunner
from shapely.geometry import box

from pixcdust.downloaders.virtual_file import VirtualFile
from pixcdust.readers.gpkg import GpkgReader
from pixcdust.readers.zarr import ZarrReader
from pixcdust.tools import pipeline_pixc


class LocalVirtualFile(VirtualFile):
    """VirtualFile on local file."""

    def __init__(self, fpath: Path):
        self._name = fpath.name
        self._path = fpath

    @property
    def name(self) -> str:
        return self._name

    def open(self) -> IO[bytes]:
        return self._path.open("rb")


@pytest.fixture
def aoi_file(request, tmp_path, lim_area_geom):
    path = tmp_path / "aoi.gpkg"
    download = request.config.getoption("--realdata")
    if download:
        lim_area_geom.to_file(path)
    else:
        gpd.GeoDataFrame(geometry=[box(-180, -90, 180, 90)], crs=4326).to_file(path)
    return path


def test_parse_variables():
    assert pipeline_pixc.parse_variables(None) is None
    assert pipeline_pixc.parse_variables("[height, water_frac]") == [
        "height",
        "water_frac",
    ]
    with pytest.raises(click.BadParameter):
        pipeline_pixc.parse_variables("height;sig0")


def test_pipeline_gpkg(monkeypatch, tmp_path, aoi_file, sample_nc):
    """The download step is replaced by a copy of the mock NetCDF file."""
    calls = {}

    def fake_download(source, gdf_aoi, dates, path_download, verbose):
        calls.update(source=source, dates=dates)
        vf = LocalVirtualFile(sample_nc)
        return [vf]

    monkeypatch.setattr(pipeline_pixc, "download_lazy", fake_download)
    path_out = tmp_path / "out.gpkg"

    result = CliRunner().invoke(
        pipeline_pixc.cli,
        [
            "--aoi", str(aoi_file),
            "--start", "2024-08-01",
            "--end", "2024-08-03",
            "-d", str(tmp_path / "dl"),
            "-v", "height,sig0",
            "gpkg", str(path_out),
        ],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    assert calls["source"] == "hydroweb-eodag"
    assert calls["dates"][1].hour == 23
    reader = GpkgReader(str(path_out))
    reader.read()
    assert len(reader.data) > 0


def test_pipeline_no_file(monkeypatch, tmp_path, aoi_file):
    monkeypatch.setattr(pipeline_pixc, "download_lazy", lambda *args: None)
    result = CliRunner().invoke(
        pipeline_pixc.cli,
        [
            "--aoi", str(aoi_file),
            "--start", "2024-08-01",
            "--end", "2024-08-03",
            "-d", str(tmp_path / "dl"),
            "zarr", str(tmp_path / "out.zarr"),
        ],
    )  # fmt: skip
    assert result.exit_code != 0
    assert "no NetCDF file found" in result.output


@pytest.mark.downloader
def test_pipeline_hnext(query_dates, tmp_path, wkt_geometry):
    result = CliRunner().invoke(
        pipeline_pixc.cli,
        [
            "--aoi", wkt_geometry,
            "--start", query_dates[0].isoformat()[:10],
            "--end", query_dates[1].isoformat()[:10],
            "--source", "hydroweb-eodag",
            "-d", str(tmp_path / "dl"),
            "-v", "height,sig0",
            "zarr", str(tmp_path / "out.zarr"),
        ],
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    reader = ZarrReader(str(tmp_path / "out.zarr"))
    reader.read()
    assert len(reader.data) > 0


@pytest.mark.downloader
def test_pipeline_podaac(query_dates, tmp_path, wkt_geometry):
    result = CliRunner().invoke(
        pipeline_pixc.cli,
        [
            "--aoi", wkt_geometry,
            "--start", query_dates[0].isoformat()[:10],
            "--end", query_dates[1].isoformat()[:10],
            "--source", "podaac",
            "-d", str(tmp_path / "dl"),
            "-v", "height,sig0",
            "gpkg", str(tmp_path / "out.gpkg"),
        ],
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    reader = GpkgReader(str(tmp_path / "out.gpkg"))
    reader.read()
    assert len(reader.data) > 0
