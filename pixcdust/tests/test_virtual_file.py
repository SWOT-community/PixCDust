from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import IO

import earthaccess
import fsspec
import pytest

from pixcdust.downloaders.hydroweb_next import Downloader, PixCDownloader
from pixcdust.downloaders.podaac import (
    PodaacDownloader,
    PodaacPixCDownloader,
    PodaacVirtualFile,
)
from pixcdust.downloaders.virtual_file import VirtualFile

CONTENT = b"\x89HDF\r\n\x1a\n"


class MemoryVirtualFile(VirtualFile):
    """VirtualFile on fsspec memory filesystem, counting opens."""

    def __init__(self, name: str):
        self._name = name
        self.open_count = 0
        with fsspec.open(f"memory://{name}", "wb") as f:
            f.write(CONTENT)

    @property
    def name(self) -> str:
        return self._name

    def open(self) -> IO[bytes]:
        self.open_count += 1
        return fsspec.open(f"memory://{self._name}", "rb").open()


def test_virtual_file_download_once(tmp_path):
    vf = MemoryVirtualFile("a.nc")

    path = vf.download(tmp_path / "out")
    vf.download(tmp_path / "out")

    assert path == tmp_path / "out" / "a.nc"
    assert path.read_bytes() == CONTENT
    assert vf.open_count == 1


class StubDownloader(Downloader):
    """Downloader without network: search returns 2 virtual files."""

    def setup(self) -> None:
        pass

    def define_query(self) -> dict:
        return {}

    def _search(self, geom=None) -> None:
        self.search_results = ["a.nc", "b.nc"]

    def _download(self) -> list:
        return []

    def _virtual_files(self) -> list[VirtualFile]:
        return [MemoryVirtualFile(name) for name in self.search_results]


def test_download_lazy(tmp_path):
    files = StubDownloader("COLL", None, path_download=tmp_path).download_lazy()

    assert [f.name for f in files] == ["a.nc", "b.nc"]
    assert not list(tmp_path.iterdir())  # nothing downloaded


def test_podaac_virtual_file(monkeypatch, tmp_path):
    url = "https://archive.podaac/SWOT_L2_HR_PIXC_x.nc"
    monkeypatch.setattr(earthaccess, "open", lambda urls: [f"opened {urls[0]}"])
    monkeypatch.setattr(
        earthaccess,
        "download",
        lambda urls, local_path: [Path(local_path) / urls[0].rsplit("/", 1)[-1]],
    )
    vf = PodaacVirtualFile(url)

    assert vf.name == "SWOT_L2_HR_PIXC_x.nc"
    assert vf.open() == f"opened {url}"
    assert vf.download(tmp_path) == tmp_path / "SWOT_L2_HR_PIXC_x.nc"


def test_podaac_virtual_files_keep_nc():
    granule = SimpleNamespace(data_links=lambda: ["https://x/a.nc", "https://x/a.xml"])
    downloader = PodaacDownloader.__new__(PodaacDownloader)
    downloader.search_results = [granule]

    assert [f.name for f in downloader._virtual_files()] == ["a.nc"]


@pytest.mark.downloader
def test_podaac_lazy_download(
    hydroweb_env,
    input_folder: Path,
    tmp_folder: Path,
    query_dates: tuple[datetime, datetime],
    wkt_geometry: str,
    expected_dl_size: dict[str, int],
):
    """Test podaac downloader.

    Require to have configured --podaac_auth with init_tests.py.
    Only run with the option --ddl.
    """
    dl_dir = tmp_folder / "download_lazy_test"
    pixcdownloader = PodaacPixCDownloader(
        wkt_geometry,
        query_dates,
        verbose=3,
        path_download=str(dl_dir),
    )

    files = pixcdownloader.download_lazy()
    # Check that no files were DL
    assert not any(dl_dir.iterdir())
    all_input_files = sorted(input_folder.glob("**/*.nc"))

    assert len(files) == len(all_input_files)

    dl_files = []
    for f in files:
        dl_files.append(f.download(dl_dir))

    for dl_f in dl_files:
        assert dl_f.stat().st_size == expected_dl_size[dl_f.name]


@pytest.mark.downloader
def test_hydroweb_next_lazy_eodag(
    hydroweb_env,
    input_folder: Path,
    tmp_folder: Path,
    query_dates: tuple[datetime, datetime],
    wkt_geometry: str,
    expected_dl_size: dict[str, int],
):
    """Test hydroweb.next eodag downloader.

    Require to have configured --hydroweb_auth with init_tests.py.
    Only run with the option --ddl.
    """
    dl_dir = tmp_folder / "download_test_lazy_eodag"
    pixcdownloader = PixCDownloader(
        wkt_geometry,
        query_dates,
        backend="eodag",
        verbose=3,
        path_download=str(dl_dir),
    )

    files = pixcdownloader.download_lazy()
    # Check that no files were DL
    assert not any(dl_dir.iterdir())
    all_input_files = sorted(input_folder.glob("**/*.nc"))

    assert len(files) == len(all_input_files)

    dl_files = []
    for f in files:
        dl_files.append(f.download(dl_dir))

    for dl_f in dl_files:
        assert dl_f.stat().st_size == expected_dl_size[dl_f.name]
