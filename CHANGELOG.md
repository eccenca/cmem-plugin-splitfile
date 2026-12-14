# Change Log

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/) and this project adheres to [Semantic Versioning](https://semver.org/)


## [Unreleased]

### Added

- Option to write result to custom target directory in DataIntegration
- Option to delete result from previous split of an input file with the same filename
- Option to group lines with the same prefix in the same file when processing sorted input
- Validate size unit parameter.
- Temporary directory parameter, for the intermediate files: the split files, and the input file downloaded through the API

### Changed

- use `cmem-client` instead of `cmem-cmempy` for all Corporate Memory API access
- Update template to v10.4.0: uv replaces poetry for builds and dependency management
- Do not delete input file on "Input file is empty" if "Delete input file" parameter is set.
- Better process termination when cancelling workflow

### Fixed

- Splitting a large file no longer fills `/tmp`, which on Kubernetes could evict and restart the whole DataIntegration pod
  - The intermediate files now go to a temporary folder in the internal projects directory, on the same volume as the input, unless a temporary directory is set
  - If that directory is not available, the system's temporary directory is used as before, with a warning in the log

## [1.0.3] 2025-02-11

### Fixed

- Do not delete input file on "Input file is empty" if "Delete input file" parameter is not set.


## [1.0.2] 2025-02-11

### Added

- Throw error if input file is empty.


## [1.0.1] 2025-02-11

### Added

- Handle cancelling of workflow.


## [1.0.0] 2024-11-14

### Added

- Initial version.

