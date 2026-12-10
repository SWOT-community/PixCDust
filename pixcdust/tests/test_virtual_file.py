from typing import IO

import fsspec

from pixcdust.downloaders.hydroweb_next import Downloader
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
