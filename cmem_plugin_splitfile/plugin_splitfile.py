"""A task splitting a text file into multiple parts with a specified size"""

import os
import re
from collections import OrderedDict
from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path
from shutil import move
from tempfile import TemporaryDirectory

from cmem_client.client import Client
from cmem_client.exceptions import FilesImportError, RepositoryModificationError
from cmem_plugin_base.dataintegration.context import ExecutionContext, ExecutionReport
from cmem_plugin_base.dataintegration.description import Icon, Plugin, PluginParameter
from cmem_plugin_base.dataintegration.entity import Entities
from cmem_plugin_base.dataintegration.parameter.choice import ChoiceParameterType
from cmem_plugin_base.dataintegration.parameter.resource import ResourceParameterType
from cmem_plugin_base.dataintegration.plugins import WorkflowPlugin
from cmem_plugin_base.dataintegration.ports import FixedNumberOfInputs
from cmem_plugin_base.dataintegration.types import (
    BoolParameterType,
    FloatParameterType,
    StringParameterType,
)
from filesplit.split import Split
from pathvalidate import is_valid_filepath

from cmem_plugin_splitfile.doc import SPLITFILE_DOC
from cmem_plugin_splitfile.split_by_grouped_prefix import SplitGroupedPrefix

DEFAULT_PROJECT_DIR = "/data/datalake"
SIZE_UNIT_KB = "kb"
SIZE_UNIT_MB = "mb"
SIZE_UNIT_GB = "gb"
SIZE_UNIT_LINES = "lines"
SIZE_UNIT_PARAMETER_CHOICES = OrderedDict(
    {
        SIZE_UNIT_KB: "KB",
        SIZE_UNIT_MB: "MB",
        SIZE_UNIT_GB: "GB",
        SIZE_UNIT_LINES: "Lines",
    }
)
SIZE_UNIT_FACTORS = {
    SIZE_UNIT_KB: 1024,
    SIZE_UNIT_MB: 1024**2,
    SIZE_UNIT_GB: 1024**3,
    SIZE_UNIT_LINES: 1,
}
MIN_CHUNK_SIZE_BYTES = 1024

SPLIT_ZERO_FILL = 9
TYPE_URI = "urn:x-eccenca:splifile"


def validate_chunk_size(
    chunk_size: float, size_unit: str, group_prefix: bool, include_header: bool
) -> list[str]:
    """Validate the size parameters, and the grouping options that depend on them"""
    errors = []
    if size_unit not in SIZE_UNIT_FACTORS:
        errors.append("Invalid size unit.")
    if size_unit == SIZE_UNIT_LINES:
        if int(chunk_size) != chunk_size or chunk_size < 1:
            errors.append("Invalid chunk size for lines.")
        if group_prefix:
            errors.append('Grouping lines with the same prefix does not support size unit "lines".')
    elif chunk_size * SIZE_UNIT_FACTORS.get(size_unit, 1) < MIN_CHUNK_SIZE_BYTES:
        errors.append(f"Minimum chunk size is {MIN_CHUNK_SIZE_BYTES} bytes.")
    if group_prefix and include_header:
        errors.append("Grouping lines with the same prefix does not support 'headers'.")
    return errors


def validate_directories(
    use_directory: bool, projects_path: str, custom_target_directory: str, temp_dir: str = ""
) -> list[str]:
    """Validate the directory parameters"""
    errors = []
    if use_directory:
        if not is_valid_filepath(projects_path.removeprefix("/")):
            errors.append('Invalid path for parameter "Internal projects directory".')
        elif not Path(projects_path).is_dir():
            errors.append(f"Directory {projects_path} does not exist.")
    if custom_target_directory and not is_valid_filepath(custom_target_directory.removeprefix("/")):
        errors.append('Invalid path for parameter "Custom target directory".')
    if temp_dir and not is_valid_filepath(temp_dir.removeprefix("/")):
        errors.append('Invalid path for parameter "Temporary directory".')
    return errors


@Plugin(
    label="Split file",
    description="Split a file into multiple parts with a specified size.",
    documentation=SPLITFILE_DOC,
    icon=Icon(package=__package__, file_name="splitfile.svg"),
    parameters=[
        PluginParameter(
            param_type=ResourceParameterType(),
            name="input_filename",
            label="Input filename",
            description="The input file to be split.",
        ),
        PluginParameter(
            param_type=FloatParameterType(),
            name="chunk_size",
            label="Chunk size",
            description="The maximum size of the chunk files.",
        ),
        PluginParameter(
            param_type=ChoiceParameterType(SIZE_UNIT_PARAMETER_CHOICES),
            name="size_unit",
            label="Size unit",
            description="""The unit of the size value: kilobyte (KB), megabyte (MB), gigabyte (GB),
            or number of lines (Lines).""",
        ),
        PluginParameter(
            param_type=BoolParameterType(),
            name="include_header",
            label="Include header",
            description="""Include the header in each split. The first line of the input file is
            treated as the header.""",
        ),
        PluginParameter(
            param_type=BoolParameterType(),
            name="delete_input_file",
            label="Delete input file",
            description="Delete the input file after splitting.",
        ),
        PluginParameter(
            param_type=BoolParameterType(),
            name="group_prefix",
            label="Group lines with the same prefix in one file.",
            description="""Group lines with the same prefix in one file. This assumes a
            sorted input file, and does not support headers or a number of lines for the split
            file size. The prefix is the first item when a line is split at whitespaces.""",
        ),
        PluginParameter(
            param_type=BoolParameterType(),
            name="use_directory",
            label="Use internal projects directory",
            description="""Use the internal projects directory of DataIntegration to fetch and store
          files, instead of using the API. If enabled, the "Internal projects directory" parameter
        has to be set. The split files will be stored in a subdirectory with the name of the
        project identifier.""",
            advanced=True,
        ),
        PluginParameter(
            param_type=StringParameterType(),
            name="projects_path",
            label="Internal projects directory",
            description="""The path to the internal projects directory. Unless a temporary
            directory is set, the intermediate files are kept in a temporary folder in it, even if
            "Use internal projects directory" is disabled.""",
            advanced=True,
        ),
        PluginParameter(
            param_type=StringParameterType(),
            name="temp_dir",
            label="Temporary directory",
            description="""The directory in which the intermediate files are kept: the split files
            before they are moved or uploaded, and the input file downloaded through the API. These
            add up to twice the size of the input file. Leave empty to use a temporary folder in
            the internal projects directory, or the system default if that directory is not
            available. Do not use `/tmp` for large files: it is usually small, and on Kubernetes,
            exceeding its size limit evicts the whole DataIntegration pod.""",
            advanced=True,
        ),
        PluginParameter(
            param_type=StringParameterType(),
            name="custom_target_directory",
            label="Custom target directory",
            description="""If enabled the output files are written to this directory instead of the
            project path. The directory needs to be accessible from DataIntegration.""",
            advanced=True,
        ),
        PluginParameter(
            param_type=BoolParameterType(),
            name="delete_previous_result",
            label="""Delete previous result.""",
            description="""Delete the previous result from splitting a file with the input filename
            from the target directory. If disabled, the output file numbering increments from the
            last chunk (only works with "Group lines with the same prefix in one file").""",
        ),
    ],
)
class SplitFilePlugin(WorkflowPlugin):
    """Split File Workflow Plugin"""

    # A plugin constructor takes one argument per PluginParameter, so its arity is
    # fixed by the plugin's configuration surface, not by a style choice here.
    def __init__(  # noqa: PLR0913, PLR0917
        self,
        input_filename: str,
        chunk_size: float,
        size_unit: str = SIZE_UNIT_MB,
        group_prefix: bool = False,
        include_header: bool = False,
        delete_input_file: bool = False,
        use_directory: bool = False,
        projects_path: str = DEFAULT_PROJECT_DIR,
        temp_dir: str = "",
        custom_target_directory: str = "",
        delete_previous_result: bool = False,
    ) -> None:
        size_unit = size_unit.lower()
        errors = []
        if not is_valid_filepath(input_filename):
            errors.append('Invalid filename for parameter "Input filename".')
        errors += validate_chunk_size(chunk_size, size_unit, group_prefix, include_header)
        errors += validate_directories(
            use_directory, projects_path, custom_target_directory, temp_dir
        )
        if errors:
            raise ValueError(" ".join(errors))

        self.lines = size_unit == SIZE_UNIT_LINES
        self.input_filename = input_filename
        self.size = int(chunk_size * SIZE_UNIT_FACTORS[size_unit])
        self.group_prefix = group_prefix
        self.projects_path = Path(projects_path)
        self.temp_dir = temp_dir
        self.custom_target_directory = custom_target_directory
        self.include_header = include_header
        self.delete_input_file = delete_input_file
        self.use_directory = use_directory
        self.delete_previous_result = delete_previous_result

        self.moved_files = 0
        self.split_filenames: list[str] = []
        self.last_file = 0
        self._client: Client | None = None

        self.input_ports = FixedNumberOfInputs([])
        self.output_port = None

    @property
    def client(self) -> Client:
        """Get the Corporate Memory client, created lazily on first access"""
        if self._client is None:
            self._client = Client.from_context(context=self.context)
        return self._client

    def file_key(self, resource_name: str) -> str:
        """Get the files repository key of a project resource"""
        return f"{self.context.task.project_id()}:{resource_name}"

    def cancel_workflow(self) -> bool:
        """Cancel workflow"""
        if hasattr(self.context, "workflow") and self.context.workflow.status() != "Running":
            self.log.info("End task (Cancelled Workflow).")
            return True
        return False

    def split_file(self, input_file_path: Path) -> None:
        """Split file"""
        if not self.group_prefix:
            self.split = Split(inputfile=str(input_file_path), outputdir=self.temp)
            self.split.splitzerofill = SPLIT_ZERO_FILL
            if self.lines:
                self.split.bylinecount(
                    linecount=self.size,
                    includeheader=self.include_header,
                    callback=self.split_callback,
                )
            else:
                self.split.bysize(
                    size=self.size,
                    newline=True,
                    includeheader=self.include_header,
                    callback=self.split_callback,
                )
        else:
            self.split = SplitGroupedPrefix(inputfile=str(input_file_path), outputdir=self.temp)
            self.split.splitzerofill = SPLIT_ZERO_FILL
            self.split.bygroupedprefix(
                maxsize=self.size, splitnum=self.last_file + 1, callback=self.split_callback
            )

    def split_callback(self, file_path: str, file_size: int) -> None:
        """Add split files to list"""
        if self.cancel_workflow():
            self.split.terminate = True
        self.log.info(f"File {Path(file_path).name} generated ({file_size} bytes)")
        self.split_filenames.append(file_path)

    def execute_split(self) -> bool:
        """Execute plugin using file system"""
        if not self.use_directory:
            self.get_file_api()
        resources_path = self.projects_path / self.context.task.project_id() / "resources"
        input_file_path = self.get_input_path(resources_path)

        if not input_file_path.exists():
            raise FileNotFoundError(f'Input file "{self.input_filename}" not found.')

        if input_file_path.stat().st_size == 0:
            if self.delete_previous_result:
                raise OSError(f'Input file "{self.input_filename}" is empty.')
            return True

        # Previous results are only deleted once the new split succeeded, so that a
        # failed or cancelled split does not leave the target without any result.
        previous_results = self.find_previous_results(resources_path)

        self.split_file(input_file_path)
        if self.cancel_workflow():
            return False

        if self.delete_previous_result:
            self.remove_previous_results(previous_results)

        for filename in self.split_filenames:
            if self.cancel_workflow():
                return False
            self.move_or_upload_output_file(filename, resources_path)
            self.moved_files += 1

        if self.delete_input_file:
            self.delete_file(input_file_path)

        return True

    def get_input_path(self, resources_path: Path) -> Path:
        """Get input file path"""
        if self.use_directory:
            return resources_path / self.input_filename
        return Path(self.temp) / Path(self.input_filename).name

    def get_target_path(self, resources_path: Path) -> Path | None:
        """Get the directory the output files are written to, or None for the API"""
        if self.custom_target_directory:
            return Path(self.custom_target_directory)
        if not self.use_directory:
            return None
        input_parent = Path(self.input_filename).parent
        if str(input_parent) != ".":
            return resources_path / input_parent
        return resources_path

    def find_previous_results(self, resources_path: Path) -> dict[str, Callable[[], None]]:
        """Find previous results, and collect the last file number.

        Returns a deleter for each previous result file, keyed by its name.
        """
        self.log.info("Checking for previous results...")
        input_path = Path(self.input_filename)
        regex = re.compile(
            rf"^{re.escape(input_path.stem)}_(\d{{{SPLIT_ZERO_FILL}}})"
            rf"{re.escape(input_path.suffix)}$"
        )

        previous_results: dict[str, Callable[[], None]] = {}
        target_path = self.get_target_path(resources_path)
        if target_path is not None:
            for file in target_path.iterdir():
                if file.is_file() and regex.match(file.name):
                    previous_results[file.name] = partial(file.unlink, missing_ok=True)
        else:
            project_id = self.context.task.project_id()
            for resource in self.client.files.get_resources(project_id=project_id):
                # Only consider results in the directory the output files are written to
                if Path(resource.full_path).parent == input_path.parent and regex.match(
                    resource.name
                ):
                    previous_results[resource.name] = partial(
                        self.client.files.delete_item, key=self.file_key(resource.full_path)
                    )

        numbers = [int(match.group(1)) for name in previous_results if (match := regex.match(name))]
        if self.group_prefix and not self.delete_previous_result and numbers:
            self.last_file = max(numbers)
        return previous_results

    def remove_previous_results(self, previous_results: dict[str, Callable[[], None]]) -> None:
        """Delete the previous result files"""
        for name, delete in previous_results.items():
            try:
                delete()
                self.log.info(f"Deleted: {name}")
            except (OSError, RepositoryModificationError) as error:
                self.log.error(f"Failed to delete {name}: {error}")

    def delete_previous_results(self, resources_path: Path) -> None:
        """Delete previous results, or collect last file number."""
        previous_results = self.find_previous_results(resources_path)
        if self.delete_previous_result:
            self.remove_previous_results(previous_results)

    def move_or_upload_output_file(self, filename: str, resources_path: Path) -> None:
        """Move or upload output file"""
        target = Path(filename).name
        target_path = self.get_target_path(resources_path)
        if target_path is not None:
            target_path.mkdir(exist_ok=True)
            move(Path(filename), target_path / target)
        else:
            self.upload_output_file(Path(filename), str(Path(self.input_filename).parent / target))

    def upload_output_file(self, file_path: Path, resource_name: str) -> None:
        """Upload an output file to the project resources.

        This streams the file straight to the files endpoint instead of going through
        ``client.files.import_item()``. The files repository is a cache over *all* file
        resources of *all* projects on the instance, and ``import_item()`` refreshes that
        cache after every upload -- which costs one request per project per uploaded file.
        Splitting into many chunks is exactly the case where that gets expensive.
        """
        project_id = self.context.task.project_id()
        url = self.client.config.url_build_api / "workspace/projects" / project_id / "files"
        with file_path.open("rb") as file:
            response = self.client.http.put(url, params={"path": resource_name}, content=file)
        if response.is_error:
            raise FilesImportError(
                f"Could not upload file '{resource_name}' to project '{project_id}' "
                f"({response.status_code})."
            )

    def delete_file(self, input_file_path: Path) -> None:
        """Delete input file"""
        if self.use_directory:
            input_file_path.unlink()
        else:
            self.client.files.delete_item(key=self.file_key(self.input_filename))

    def get_file_api(self) -> None:
        """Stream resource to temp folder using the API"""
        file_path = Path(self.temp) / Path(self.input_filename).name
        self.client.files.export_item(
            key=self.file_key(self.input_filename), path=file_path, replace=True
        )

    def check_directories_exist(self) -> None:
        """Check that the custom target and temporary directories exist, if set"""
        for directory in (self.custom_target_directory, self.temp_dir):
            if directory and not Path(directory).is_dir():
                raise ValueError(f"Directory {directory} does not exist.")

    def temp_parent(self) -> str | None:
        """Get the directory to create the temporary directory in, or None for the system default.

        The intermediate files add up to twice the size of the input. The system default is
        usually /tmp, which on Kubernetes is a small emptyDir: exceeding its size limit evicts
        the whole DataIntegration pod. So the projects directory, on the volume holding the
        input, is preferred.
        """
        if self.temp_dir:
            return self.temp_dir
        if self.projects_path.is_dir() and os.access(self.projects_path, os.W_OK):
            return str(self.projects_path)
        self.log.warning(
            f"Directory {self.projects_path} is not available, so the intermediate files are "
            "kept in the system's temporary directory."
        )
        return None

    def execute(
        self,
        # This task has no input ports, so it never reads inputs - but the
        # signature is the one WorkflowPlugin declares.
        inputs: Sequence[Entities],  # noqa: ARG002
        context: ExecutionContext,
    ) -> None:
        """Execute plugin with temporary directory"""
        self.check_directories_exist()

        self.context = context
        context.report.update(ExecutionReport(entity_count=0, operation_desc="files generated"))

        if self.cancel_workflow():
            context.report.update(
                ExecutionReport(entity_count=0, operation_desc="files generated (cancelled")
            )
            return

        with TemporaryDirectory(
            dir=self.temp_parent(), prefix=".cmem-plugin-splitfile-"
        ) as self.temp:
            finished = self.execute_split()

        operation_desc = "file generated" if self.moved_files == 1 else "files generated"
        if not finished:
            operation_desc += " (cancelled)"
        context.report.update(
            ExecutionReport(entity_count=self.moved_files, operation_desc=operation_desc)
        )
