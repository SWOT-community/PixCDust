from datetime import datetime
from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import Polygon

from pixcdust.tests.init_tests import AREA, DATES, JsonTestsSettings, init_hydroweb_env

MOCK_DATA_DIR = Path(__file__).parent / "mock_data"
SAMPLE_NC = MOCK_DATA_DIR / "swot_pixc.nc"


def pytest_addoption(parser: pytest.Parser):
    parser.addoption(
        "--dl", action="store_true", default=False, help="run dowloaders tests"
    )
    parser.addoption(
        "--realdata",
        action="store_true",
        default=False,
        help="run tests on real SWOT data (requires API key)",
    )


def pytest_configure(config: pytest.Config):
    config.addinivalue_line("markers", "downloader: mark test as testing downloads")
    config.addinivalue_line(
        "markers", "realdata: mark test as requireing real SWOT data"
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]):
    skip_dl = pytest.mark.skip(reason="need --dl option to run")
    skip_realdata = pytest.mark.skip(
        reason="need --realdata option and a configured input_folder"
    )
    for item in items:
        if "downloader" in item.keywords and not config.getoption("--dl"):
            item.add_marker(skip_dl)
        if "realdata" in item.keywords and not config.getoption("--realdata"):
            item.add_marker(skip_realdata)


@pytest.fixture(scope="session")
def tests_settings() -> JsonTestsSettings:
    return JsonTestsSettings()


@pytest.fixture(scope="session")
def sample_nc() -> Path:
    assert SAMPLE_NC.is_file()
    print(SAMPLE_NC)
    return SAMPLE_NC


@pytest.fixture(scope="session")
def input_folder(tests_settings: JsonTestsSettings) -> Path:
    try:
        return tests_settings.input_folder
    except KeyError:
        return MOCK_DATA_DIR


@pytest.fixture(scope="session")
def input_files(request: pytest.FixtureRequest, input_folder: Path) -> list[Path]:
    real_data = request.config.getoption("--realdata")
    if real_data:
        files: list[Path] = sorted(input_folder.glob("**/*.nc"))
        assert files, f"aucun .nc dans {input_folder.resolve()}"
    else:
        files = [SAMPLE_NC]
    return files


@pytest.fixture(scope="session")
def first_file(input_files: list[Path], sample_nc: Path) -> Path:
    return input_files[0]


@pytest.fixture(scope="session")
def tmp_folder(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("pixcdust-test")


@pytest.fixture(scope="session")
def lim_area_geom(request: pytest.FixtureRequest) -> gpd.GeoDataFrame:
    """Geometry used as area of interest of limited area tests."""
    real_data = request.config.getoption("--realdata")
    if real_data:
        lim_area_pol = Polygon(
            [
                (-1.50580, 43.39543),
                (-1.36597, 43.39543),
                (-1.36597, 43.56471),
                (-1.50580, 43.56471),
                (-1.50580, 43.39543),
            ]
        )
    else:
        lim_area_pol = Polygon(
            [
                (-52.76597, 4.46150),
                (-52.76597, 5.17907),
                (-52.90580, 5.17907),
                (-52.90580, 4.46150),
                (-52.76597, 4.46150),
            ]
        )
    return gpd.GeoDataFrame(index=[0], crs="epsg:4326", geometry=[lim_area_pol])


@pytest.fixture(scope="session")
def query_dates() -> tuple[datetime, datetime]:
    return DATES


@pytest.fixture(scope="session")
def wkt_geometry() -> str:
    return AREA


@pytest.fixture(scope="session")
def expected_dl_size() -> dict[str, int]:

    return {
        "SWOT_L2_HR_PIXC_019_113_231L_20240803T194540_20240803T194551_PGD0_01.nc": 792274702,
        "SWOT_L2_HR_PIXC_019_070_078L_20240802T062800_20240802T062805_PGD0_01.nc": 160376049,
    }


@pytest.fixture()
def hydroweb_env(tests_settings: JsonTestsSettings) -> None:
    init_hydroweb_env(tests_settings)
