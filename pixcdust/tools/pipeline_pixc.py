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
"""Download SWOT PIXC files over an area of interest, then convert them."""

import datetime
from pathlib import Path

import click
import geopandas as gpd
from shapely import wkt
from shapely.errors import ShapelyError
from tqdm import tqdm

from pixcdust.converters.core import Converter
from pixcdust.converters.gpkg import Nc2GpkgConverter
from pixcdust.converters.shapefile import Nc2ShpConverter
from pixcdust.converters.zarr import Nc2ZarrConverter
from pixcdust.downloaders.hydroweb_next import PixCDownloader
from pixcdust.downloaders.podaac import PodaacPixCDownloader
from pixcdust.downloaders.virtual_file import VirtualFile

CONVERTERS = {
    "gpkg": Nc2GpkgConverter,
    "zarr": Nc2ZarrConverter,
    "shp": Nc2ShpConverter,
}


class AoiParamType(click.ParamType):
    """AOI given as a vector file path or a WKT polygon (EPSG:4326)."""

    name = "aoi"

    def convert(self, value, param, ctx):
        if isinstance(value, gpd.GeoDataFrame):
            return value
        if Path(value).is_file():
            return gpd.read_file(value).to_crs(epsg=4326)
        try:
            geom = wkt.loads(value)
        except ShapelyError:
            self.fail(
                f"{value!r} is neither an existing file nor a valid WKT", param, ctx
            )
        if geom.geom_type not in ("Polygon", "MultiPolygon"):
            self.fail(f"WKT must be a (Multi)Polygon, got {geom.geom_type}", param, ctx)
        return gpd.GeoDataFrame(geometry=[geom], crs="EPSG:4326")


def parse_variables(variables: str | None) -> list[str] | None:
    """Split a comma-separated list of variable names.

    Args:
        variables: Variable names separated with commas, e.g. "height,sig0".

    Raises:
        click.BadParameter: if a name is not a valid variable name.

    Returns:
        The list of variable names, or None if no variables were given.
    """
    if variables is None:
        return None
    list_vars = [var.strip() for var in variables.strip("()[]").split(",")]
    for var in list_vars:
        if not var.isidentifier():
            raise click.BadParameter(
                f"invalid variable name '{var}'", param_hint="'-v' / '--variables'"
            )
    return list_vars


def download_lazy(
    source: str,
    gdf_aoi: gpd.GeoDataFrame,
    dates: tuple[datetime.datetime, datetime.datetime],
    path_download: Path,
    verbose: int,
) -> list[VirtualFile]:
    """Search and download the PIXC files matching the area and dates.

    Args:
        source: Data provider: "hydroweb-eodag" or "podaac".
        gdf_aoi: Area of interest, used as search geometry.
        dates: Minimum and maximum dates of the search.
        path_download: Download directory.
        verbose: Verbose level of the downloader.
    """
    kwargs = {
        "geometry": gdf_aoi,
        "dates": dates,
        "path_download": path_download,
        "verbose": verbose,
    }
    if source == "podaac":
        downloader = PodaacPixCDownloader(**kwargs)
    elif source == "hydroweb-eodag":
        downloader = PixCDownloader(backend="eodag", **kwargs)
    return downloader.download_lazy()


@click.command()
@click.option(
    "--aoi",
    type=AoiParamType(),
    required=True,
    help="Area of interest: vector file path, or WKT polygon in EPSG:4326.",
)
@click.option(
    "--start",
    type=click.DateTime(formats=["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"]),
    required=True,
    help="Start date of the search (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS).",
)
@click.option(
    "--end",
    type=click.DateTime(formats=["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"]),
    required=True,
    help="End date of the search. A date without time includes the whole day.",
)
@click.option(
    "-s",
    "--source",
    type=click.Choice(["hydroweb-eodag", "podaac"]),
    default="hydroweb-eodag",
    help="Data provider. hydroweb needs HYDROWEB_API_KEY, podaac needs "
    "EARTHDATA_TOKEN.",
)
@click.option(
    "-d",
    "--download-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=Path("/tmp/hydroweb_next"),
    show_default=True,
    help="Directory where the NetCDF files are downloaded.",
)
@click.option(
    "-v",
    "--variables",
    type=click.STRING,
    default=None,
    help="Variables of interest to extract from SWOT PIXC files, "
    "separated with commas ','.",
)
@click.option(
    "-m",
    "--mode",
    type=click.Choice(["w", "o"]),
    help="Mode for writing in database",
    default="w",
)
@click.option("--verbose", type=click.IntRange(0, 3), default=1, show_default=True)
@click.argument(
    "format_out",
    type=click.Choice(list(CONVERTERS), case_sensitive=False),
)
@click.argument(
    "path_out",
    type=click.Path(),
)
def cli(
    aoi: gpd.GeoDataFrame,
    start: datetime.datetime,
    end: datetime.datetime,
    source: str,
    download_dir: Path,
    variables: str | None,
    mode: str,
    verbose: int,
    format_out: str,
    path_out: str,
):
    """Download SWOT PIXC files then convert them to FORMAT_OUT in PATH_OUT.

    Every NetCDF file found in the download directory is converted, including
    files downloaded by a previous run.

    \f
    Args:
        aoi: Path of the area of interest.
        start: Start date of the search.
        end: End date of the search.
        source: Data provider.
        download_dir: Download directory of the NetCDF files.
        variables: Optionally only convert these variables.
        mode: Writing mode of the output. Must be 'w'(write/append) or 'o'(overwrite).
        verbose: Verbose level of the downloader.
        format_out: File format to convert to.
        path_out: Output path of the conversion.
    """
    list_vars = parse_variables(variables)
    if end.time() == datetime.time(0):
        end = datetime.datetime.combine(end.date(), datetime.time(23, 59, 59))
    if end < start:
        raise click.BadParameter("must be after --start", param_hint="'--end'")

    download_dir.mkdir(parents=True, exist_ok=True)

    vfs = download_lazy(source, aoi, (start, end), download_dir, verbose)

    if not vfs:
        raise click.ClickException(f"no NetCDF file found in {download_dir}")
    click.echo(f"converting {len(vfs)} file(s) to {format_out}: {path_out}")

    init = mode == "o"
    for vf in tqdm(vfs):
        vfp = vf.download(download_dir)
        pixc: Converter = CONVERTERS[format_out.lower()](
            vfp,
            variables=list_vars,
            area_of_interest=aoi,
        )
        pixc.database_from_nc(path_out, mode=mode)
        vfp.unlink()
        if init:
            # In case of overwrite, only the first file must overwrite the result
            mode = "w"
            init = False


def main():
    cli(prog_name="pipeline_pixc")


if __name__ == "__main__":
    main()
