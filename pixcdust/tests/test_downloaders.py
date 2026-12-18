from datetime import datetime
from pathlib import Path

import pytest

from pixcdust.tests.init_tests import download_test_data, download_test_data_podaac


@pytest.mark.downloader
def test_hydroweb_next(
    hydroweb_env,
    input_folder: Path,
    tmp_folder: Path,
    query_dates: tuple[datetime, datetime],
    wkt_geometry: str,
    expected_dl_size: dict[str, int],
):
    """Test hydroweb.next default downloader.

    Require to have configured --hydroweb_auth with init_tests.py.
    Only run with the option --ddl.
    """
    dl_dir = tmp_folder / "download_test"
    download_test_data(dl_dir, "default", query_dates, wkt_geometry)

    dl_files = sorted(dl_dir.glob("**/*.nc"))
    all_input_files = sorted(input_folder.glob("**/*.nc"))
    assert len(dl_files) == len(all_input_files)

    #    for dl_f, input_f in zip(dl_files, all_input_files):
    #        assert dl_f.stat().st_size == input_f.stat().st_size
    for dl_f in dl_files:
        assert dl_f.stat().st_size == expected_dl_size[dl_f.name]


@pytest.mark.downloader
def test_hydroweb_next_eodag(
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
    dl_dir = tmp_folder / "download_test_eodag"
    download_test_data(dl_dir, "eodag", query_dates, wkt_geometry)

    # fix: avoid listing eodag's .download repo
    dl_files = sorted(dl_dir.glob("**/[!.]*.nc"))
    all_input_files = sorted(input_folder.glob("**/*.nc"))
    assert len(dl_files) == len(all_input_files)

    #    for dl_f, input_f in zip(dl_files, all_input_files):
    #        assert dl_f.stat().st_size == input_f.stat().st_size
    for dl_f in dl_files:
        assert dl_f.stat().st_size == expected_dl_size[dl_f.name]


@pytest.mark.downloader
def test_podaac_download(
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
    dl_dir = tmp_folder / "download_test"
    download_test_data_podaac(dl_dir, query_dates, wkt_geometry)

    dl_files = sorted(dl_dir.glob("*.nc"))
    all_input_files = sorted(input_folder.glob("**/*.nc"))
    assert len(dl_files) == len(all_input_files)

    #    for dl_f, input_f in zip(dl_files, all_input_files):
    #        assert dl_f.stat().st_size == input_f.stat().st_size
    for dl_f in dl_files:
        assert dl_f.stat().st_size == expected_dl_size[dl_f.name]
