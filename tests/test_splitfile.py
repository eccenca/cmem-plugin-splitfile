"""Plugin tests."""

import os
from collections.abc import Generator
from contextlib import suppress
from filecmp import cmp
from pathlib import Path
from shutil import copy, rmtree
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

import pytest
from cmem_client.client import Client
from cmem_client.exceptions import FilesNotFoundError, RepositoryItemNotFoundError
from cmem_client.models.project import Project
from cmem_client.repositories.protocols.import_item import ImportConflictPolicy
from cmem_plugin_base.testing import TestExecutionContext

from cmem_plugin_splitfile.plugin_splitfile import SPLIT_ZERO_FILL, SplitFilePlugin
from cmem_plugin_splitfile.split_by_grouped_prefix import GroupTooLargeError, SplitGroupedPrefix

from . import __path__

UUID4 = "fc26980a17144b20ad8138d2493f0c2b"
PROJECT_ID = f"project_{UUID4}"
TEST_FILENAME = f"{UUID4}.nt"
CUSTOM_DIR = Path(__path__[0]) / PROJECT_ID / "custom"

needs_cmem = pytest.mark.skipif(
    os.environ.get("CMEM_BASE_URI", "") == "",
    reason="Needs eccenca Corporate Memory configuration",
)


def get_client() -> Client:
    """Get a client for the test project"""
    return Client.from_context(context=TestExecutionContext(PROJECT_ID))


def read_resource(resource_name: str) -> bytes:
    """Read a project resource of the test project"""
    return bytes(get_client().files.read(f"{PROJECT_ID}:{resource_name}"))


def import_resource(client: Client, path: Path, resource_name: str) -> None:
    """Upload a local file as a project resource of the test project"""
    client.files.import_item(
        path=path,
        key=f"{PROJECT_ID}:{resource_name}",
        on_conflict=ImportConflictPolicy.REPLACE,
    )


@pytest.fixture
def setup_filesystem() -> Generator[None, Any]:
    """Set up Validate test"""
    client = get_client()
    client.projects.delete_item(PROJECT_ID, skip_if_missing=True)
    with suppress(Exception):
        rmtree(Path(__path__[0]) / PROJECT_ID)

    client.projects.create_item(Project(name=PROJECT_ID))

    (Path(__path__[0]) / PROJECT_ID / "resources").mkdir(parents=True, exist_ok=True)
    copy(
        Path(__path__[0]) / "test_files" / TEST_FILENAME,
        Path(__path__[0]) / PROJECT_ID / "resources",
    )
    (Path(__path__[0]) / PROJECT_ID / "resources" / f"empty_{TEST_FILENAME}").open("w").close()

    CUSTOM_DIR.mkdir(exist_ok=True)
    for n in range(2):
        filename = f"{UUID4}_{'0' * (SPLIT_ZERO_FILL - 1)}{n + 1}.nt"
        (Path(__path__[0]) / PROJECT_ID / "resources" / filename).open("w").close()
        (CUSTOM_DIR / filename).open("w").close()

    yield

    rmtree(Path(__path__[0]) / PROJECT_ID)
    client.projects.delete_item(PROJECT_ID)


@pytest.fixture
def setup_api() -> Generator[None, Any]:
    """Set up Validate test"""
    client = get_client()
    client.projects.delete_item(PROJECT_ID, skip_if_missing=True)
    with suppress(Exception):
        rmtree(Path(__path__[0]) / PROJECT_ID)

    client.projects.create_item(Project(name=PROJECT_ID))

    staging_path = Path(__path__[0]) / PROJECT_ID / "resources"
    staging_path.mkdir(parents=True, exist_ok=True)
    import_resource(client, Path(__path__[0]) / "test_files" / TEST_FILENAME, TEST_FILENAME)

    empty_file = staging_path / f"empty_{TEST_FILENAME}"
    empty_file.open("w").close()
    import_resource(client, empty_file, f"empty_{TEST_FILENAME}")

    CUSTOM_DIR.mkdir(parents=True, exist_ok=True)
    for n in range(2):
        filename = f"{UUID4}_{'0' * (SPLIT_ZERO_FILL - 1)}{n + 1}.nt"
        previous_result = staging_path / filename
        previous_result.open("w").close()
        import_resource(client, previous_result, filename)
        (CUSTOM_DIR / filename).open("w").close()

    yield

    rmtree(Path(__path__[0]) / PROJECT_ID)
    client.projects.delete_item(PROJECT_ID)


@pytest.fixture
def setup_no_file() -> Generator[None, Any]:
    """Set up Validate test"""
    client = get_client()
    client.projects.delete_item(PROJECT_ID, skip_if_missing=True)
    client.projects.create_item(Project(name=PROJECT_ID))

    yield

    client.projects.delete_item(PROJECT_ID)


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_size() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt",
        )

    if not (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_size_custom_target() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        custom_target_directory=str(CUSTOM_DIR),
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            CUSTOM_DIR / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt",
        )

    if not (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_size_custom_target() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        custom_target_directory=str(CUSTOM_DIR),
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            CUSTOM_DIR / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt",
        )

    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_size_header() -> None:
    """Test split by size with header using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        include_header=True,
        projects_path=__path__[0],
        use_directory=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_size_header_00000000{n + 1}.nt",
        )

    if not (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_size() -> None:
    """Test split by size using API"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        f = read_resource(f"{UUID4}_00000000{n + 1}.nt")
        assert (
            f
            == (Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt")
            .open("rb")
            .read()
        )

    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_size_delete() -> None:
    """Test split by size using file system and delete input file"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        delete_input_file=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt",
        )

    if (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).exists():
        raise FileExistsError("Input file not deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_size_delete() -> None:
    """Test split by size using API and delete input file"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        delete_input_file=True,
        use_directory=False,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        f = read_resource(f"{UUID4}_00000000{n + 1}.nt")
        assert (
            f
            == (Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt")
            .open("rb")
            .read()
        )

    with pytest.raises(FilesNotFoundError, match="not found in project"):
        read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_lines() -> None:
    """Test split by lines using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=40,
        size_unit="Lines",
        projects_path=__path__[0],
        use_directory=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_lines_00000000{n + 1}.nt",
        )


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_lines_header() -> None:
    """Test split by lines with header using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=40,
        size_unit="Lines",
        include_header=True,
        projects_path=__path__[0],
        use_directory=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_lines_header_00000000{n + 1}.nt",
        )


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_group_prefix_filesystem_delete_previous() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        group_prefix=True,
        delete_previous_result=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_group_00000000{n + 1}.nt",
        )

    if not (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_group_prefix_filesystem_increment() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        group_prefix=True,
        delete_previous_result=False,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        assert cmp(
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 3}.nt",
            Path(__path__[0]) / "test_files" / f"{UUID4}_group_00000000{n + 1}.nt",
        )

    if not (Path(__path__[0]) / PROJECT_ID / "resources" / TEST_FILENAME).is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_group_prefix_api_delete_previous() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        group_prefix=True,
        delete_previous_result=True,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        f = read_resource(f"{UUID4}_00000000{n + 1}.nt")
        assert (
            f
            == (Path(__path__[0]) / "test_files" / f"{UUID4}_group_00000000{n + 1}.nt")
            .open("rb")
            .read()
        )

    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_group_prefix_api_increment() -> None:
    """Test split by size using file system"""
    SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        group_prefix=True,
        delete_previous_result=False,
    ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    for n in range(3):
        f = read_resource(f"{UUID4}_00000000{n + 3}.nt")
        assert (
            f
            == (Path(__path__[0]) / "test_files" / f"{UUID4}_group_00000000{n + 1}.nt")
            .open("rb")
            .read()
        )

    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_empty_file_delete_previous() -> None:
    """Test split by size using API"""
    input_file = f"empty_{TEST_FILENAME}"
    plugin = SplitFilePlugin(
        input_filename=input_file,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
    )
    plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))
    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_empty_file() -> None:
    """Test split by size using API"""
    input_file = f"empty_{TEST_FILENAME}"
    plugin = SplitFilePlugin(
        input_filename=input_file,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        delete_previous_result=True,
    )
    with pytest.raises(OSError, match=f'Input file "{input_file}" is empty.'):
        plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))
    read_resource(TEST_FILENAME)


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_empty_file() -> None:
    """Test empty input file using file system"""
    input_file = f"empty_{TEST_FILENAME}"
    plugin = SplitFilePlugin(
        input_filename=input_file,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
    )
    plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))
    if not (Path(__path__[0]) / PROJECT_ID / "resources" / f"empty_{TEST_FILENAME}").is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_filesystem_empty_file_delete_previous() -> None:
    """Test empty input file using file system"""
    input_file = f"empty_{TEST_FILENAME}"
    plugin = SplitFilePlugin(
        input_filename=input_file,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        delete_previous_result=True,
    )
    with pytest.raises(OSError, match=f'Input file "{input_file}" is empty.'):
        plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))
    if not (Path(__path__[0]) / PROJECT_ID / "resources" / f"empty_{TEST_FILENAME}").is_file():
        raise OSError("Input file deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_delete_previous_files_filesystem() -> None:
    """Test delete previous result using file system"""
    resources_path = Path(__path__[0]) / PROJECT_ID / "resources"
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        delete_previous_result=True,
    )
    plugin.context = TestExecutionContext(PROJECT_ID)
    plugin.delete_previous_results(resources_path)

    for n in range(2):
        if (Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt").is_file():
            raise OSError("File not deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_delete_previous_files_custom_target_filesystem() -> None:
    """Test delete previous result using file system"""
    resources_path = Path(__path__[0]) / PROJECT_ID / "resources"
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        delete_previous_result=True,
        custom_target_directory=str(CUSTOM_DIR),
    )
    plugin.context = TestExecutionContext(PROJECT_ID)
    plugin.delete_previous_results(resources_path)

    for n in range(2):
        if (CUSTOM_DIR / f"{UUID4}_00000000{n + 1}.nt").is_file():
            raise OSError("File not deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_delete_previous_files_custom_target_api() -> None:
    """Test delete previous result using API"""
    resources_path = Path(__path__[0]) / PROJECT_ID / "resources"
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        delete_previous_result=True,
        custom_target_directory=str(CUSTOM_DIR),
    )
    plugin.context = TestExecutionContext(PROJECT_ID)
    plugin.delete_previous_results(resources_path)

    for n in range(2):
        if (CUSTOM_DIR / f"{UUID4}_00000000{n + 1}.nt").is_file():
            raise OSError("File not deleted.")


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_delete_previous_files_api() -> None:
    """Test delete previous result using API"""
    resources_path = Path(__path__[0]) / PROJECT_ID / "resources"
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
        delete_previous_result=True,
    )
    plugin.context = TestExecutionContext(PROJECT_ID)
    plugin.delete_previous_results(resources_path)
    resources = [r.name for r in get_client().files.get_resources(project_id=PROJECT_ID)]
    for n in range(2):
        if f"{UUID4}_00000000{n + 1}.nt" in resources:
            raise OSError("File not deleted.")


def test_parameter_validation() -> None:
    """Test parameter validation"""
    with pytest.raises(ValueError, match="Invalid filename for parameter"):
        SplitFilePlugin(input_filename="", chunk_size=3, projects_path=__path__[0])

    with pytest.raises(ValueError, match="Invalid size unit"):
        SplitFilePlugin(
            input_filename="file", chunk_size=3, size_unit="", projects_path=__path__[0]
        )

    SplitFilePlugin(
        input_filename="file", chunk_size=1, size_unit="lines", projects_path=__path__[0]
    )
    with pytest.raises(ValueError, match="Invalid chunk size for lines"):
        SplitFilePlugin(
            input_filename="file", chunk_size=1.5, size_unit="lines", projects_path=__path__[0]
        )

    with pytest.raises(ValueError, match="Invalid chunk size for lines"):
        SplitFilePlugin(
            input_filename="file", chunk_size=-1, size_unit="lines", projects_path=__path__[0]
        )

    with pytest.raises(ValueError, match="Minimum chunk size is 1024 bytes"):
        SplitFilePlugin(
            input_filename="file", size_unit="KB", chunk_size=0.5, projects_path=__path__[0]
        )

    SplitFilePlugin(
        input_filename="file", size_unit="MB", chunk_size=0.001, projects_path=__path__[0]
    )
    with pytest.raises(ValueError, match="Minimum chunk size is 1024 bytes"):
        SplitFilePlugin(
            input_filename="file", size_unit="MB", chunk_size=0.0004, projects_path=__path__[0]
        )

    SplitFilePlugin(
        input_filename="file", size_unit="GB", chunk_size=0.000001, projects_path=__path__[0]
    )
    with pytest.raises(ValueError, match="Minimum chunk size is 1024 bytes"):
        SplitFilePlugin(
            input_filename="file", size_unit="GB", chunk_size=0.0000005, projects_path=__path__[0]
        )

    with pytest.raises(ValueError, match="Invalid path for parameter"):
        SplitFilePlugin(input_filename="file", chunk_size=3, use_directory=True, projects_path="?")

    projects_path = f"/{UUID4}"
    with pytest.raises(ValueError, match=f"Directory {projects_path} does not exist"):
        SplitFilePlugin(
            input_filename="file", chunk_size=3, use_directory=True, projects_path=projects_path
        )

    with pytest.raises(
        ValueError, match=r'Grouping lines with the same prefix does not support size unit "lines".'
    ):
        SplitFilePlugin(
            input_filename="file",
            chunk_size=3,
            size_unit="lines",
            use_directory=True,
            projects_path=projects_path,
            group_prefix=True,
        )

    with pytest.raises(
        ValueError, match=r"Grouping lines with the same prefix does not support 'headers'."
    ):
        SplitFilePlugin(
            input_filename="file",
            chunk_size=3,
            include_header=True,
            use_directory=True,
            projects_path=projects_path,
            group_prefix=True,
        )

    # Messages of several errors are joined with a space, each keeping its period
    with pytest.raises(
        ValueError,
        match=(
            r'^Grouping lines with the same prefix does not support size unit "lines"\. '
            rf"Directory {projects_path} does not exist\.$"
        ),
    ):
        SplitFilePlugin(
            input_filename="file",
            chunk_size=3,
            size_unit="lines",
            use_directory=True,
            projects_path=projects_path,
            group_prefix=True,
        )

    # The custom target directory is validated when the API is used as well
    with pytest.raises(ValueError, match='Invalid path for parameter "Custom target directory"'):
        SplitFilePlugin(
            input_filename="file",
            chunk_size=3,
            size_unit="KB",
            use_directory=False,
            custom_target_directory="?",
        )


def read_groups(path: Path) -> list[bytes]:
    """Return the prefixes of the lines of a split file"""
    return [line.split(None, 1)[0] for line in path.read_bytes().splitlines()]


def test_group_prefix_keeps_groups_intact(tmp_path: Path) -> None:
    """A group following a smaller one is moved to a new file as a whole"""
    lines = (Path(__path__[0]) / "test_files" / TEST_FILENAME).read_bytes().splitlines(True)
    groups: dict[bytes, list[bytes]] = {}
    for line in lines:
        groups.setdefault(line.split(None, 1)[0], []).append(line)
    # subject3 (1500 bytes) before subject1 (2991 bytes): with 3 KB, subject1 does not
    # fit into the rest of the first file and has to start the second one.
    order = sorted(groups, key=lambda prefix: [b"3>", b"1>", b"2>", b"4>"].index(prefix[-2:]))
    content = b"".join(line for prefix in order for line in groups[prefix])
    input_file = tmp_path / "input.nt"
    input_file.write_bytes(content)
    output_dir = tmp_path / "output"
    output_dir.mkdir()

    reported: list[tuple[str, int]] = []
    split = SplitGroupedPrefix(inputfile=str(input_file), outputdir=str(output_dir))
    split.splitzerofill = SPLIT_ZERO_FILL
    split.bygroupedprefix(
        maxsize=3 * 1024, callback=lambda path, size: reported.append((path, size))
    )

    files = sorted(output_dir.iterdir())
    assert [Path(path) for path, _ in reported] == files
    assert b"".join(file.read_bytes() for file in files) == content
    seen: set[bytes] = set()
    for file in files:
        assert file.stat().st_size <= 3 * 1024
        prefixes = set(read_groups(file))
        assert not prefixes & seen, f"a group is split across files at {file.name}"
        seen |= prefixes
    assert [set(read_groups(file)) for file in files] == [
        {order[0]},
        {order[1]},
        {order[2], order[3]},
    ]


def test_group_prefix_packs_groups(tmp_path: Path) -> None:
    """Groups that fit together share a file"""
    input_file = tmp_path / "input.nt"
    input_file.write_bytes((Path(__path__[0]) / "test_files" / TEST_FILENAME).read_bytes())
    output_dir = tmp_path / "output"
    output_dir.mkdir()

    split = SplitGroupedPrefix(inputfile=str(input_file), outputdir=str(output_dir))
    split.bygroupedprefix(maxsize=5 * 1024)

    # subject1 (2991 bytes) and subject2 (1875 bytes) fit into 5 KB together
    files = sorted(output_dir.iterdir())
    assert [len(set(read_groups(file))) for file in files] == [2, 2]


def test_group_prefix_group_too_large(tmp_path: Path) -> None:
    """A group larger than the maximum file size is an error, and no file is reported"""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    reported: list[str] = []
    split = SplitGroupedPrefix(
        inputfile=str(Path(__path__[0]) / "test_files" / TEST_FILENAME),
        outputdir=str(output_dir),
    )
    with pytest.raises(GroupTooLargeError, match="exceeds max file size"):
        split.bygroupedprefix(maxsize=1024, callback=lambda path, _: reported.append(path))
    assert reported == []


@needs_cmem
@pytest.mark.usefixtures("setup_filesystem")
def test_group_prefix_size_error() -> None:
    """Test split by size using file system"""
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=1,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
        group_prefix=True,
        delete_previous_result=True,
    )

    with pytest.raises(
        ValueError,
        match=r'Group with prefix "<http://example.org/subject1>" exceeds max file size.',
    ):
        plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    # A failed split keeps the previous result
    for n in range(2):
        assert (
            Path(__path__[0]) / PROJECT_ID / "resources" / f"{UUID4}_00000000{n + 1}.nt"
        ).is_file()


@needs_cmem
@pytest.mark.usefixtures("setup_no_file")
def test_api_no_file() -> None:
    """Test missing input file using file system"""
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=False,
    )
    with pytest.raises(RepositoryItemNotFoundError, match=r"Repository item .* not found\."):
        plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))


@needs_cmem
@pytest.mark.usefixtures("setup_no_file")
def test_filesystem_no_file() -> None:
    """Test missing input file using file system"""
    plugin = SplitFilePlugin(
        input_filename=TEST_FILENAME,
        chunk_size=3,
        size_unit="KB",
        projects_path=__path__[0],
        use_directory=True,
    )
    with pytest.raises(FileNotFoundError, match=f'Input file "{TEST_FILENAME}" not found.'):
        plugin.execute(inputs=[], context=TestExecutionContext(PROJECT_ID))


def test_temp_parent(tmp_path: Path) -> None:
    """Test where the temporary directory for the intermediate files is created"""
    plugin = SplitFilePlugin(input_filename="file", chunk_size=3, projects_path=str(tmp_path))
    assert plugin.temp_parent() == str(tmp_path)

    custom = tmp_path / "custom"
    plugin = SplitFilePlugin(
        input_filename="file", chunk_size=3, projects_path=str(tmp_path), temp_dir=str(custom)
    )
    assert plugin.temp_parent() == str(custom)

    plugin = SplitFilePlugin(input_filename="file", chunk_size=3, projects_path=f"/{UUID4}")
    assert plugin.temp_parent() is None


def test_temp_dir_validation() -> None:
    """Test the validation of the temporary directory"""
    with pytest.raises(ValueError, match='Invalid path for parameter "Temporary directory"'):
        SplitFilePlugin(input_filename="file", chunk_size=3, temp_dir="?")

    temp_dir = f"/{UUID4}"
    with pytest.raises(ValueError, match=f"Directory {temp_dir} does not exist"):
        SplitFilePlugin(
            input_filename="file", chunk_size=3, temp_dir=temp_dir
        ).check_directories_exist()


@needs_cmem
@pytest.mark.usefixtures("setup_api")
def test_api_size_temp_dir(tmp_path: Path) -> None:
    """Test that the intermediate files are kept in the temporary directory, and removed"""
    with patch(
        "cmem_plugin_splitfile.plugin_splitfile.TemporaryDirectory", wraps=TemporaryDirectory
    ) as temporary_directory:
        SplitFilePlugin(
            input_filename=TEST_FILENAME,
            chunk_size=3,
            size_unit="KB",
            projects_path=__path__[0],
            temp_dir=str(tmp_path),
            use_directory=False,
        ).execute(inputs=[], context=TestExecutionContext(PROJECT_ID))

    assert temporary_directory.call_args.kwargs["dir"] == str(tmp_path)
    assert list(tmp_path.iterdir()) == []
    for n in range(3):
        assert (
            read_resource(f"{UUID4}_00000000{n + 1}.nt")
            == (Path(__path__[0]) / "test_files" / f"{UUID4}_size_00000000{n + 1}.nt").read_bytes()
        )
