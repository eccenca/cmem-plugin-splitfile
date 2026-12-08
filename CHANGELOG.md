# Change Log

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/) and this project adheres to [Semantic Versioning](https://semver.org/)


## [Unreleased]

### Added

- Option to write result to custom target directory in DataIntegration
- Option to delete result from previous split of an input file with the same filename
- Option to group lines with the same prefix in the same file when processing sorted input
- Validate size unit parameter.

### Changed

- use `cmem-client` instead of `cmem-cmempy` for all Corporate Memory API access
- Update template to v10.2.1: uv replaces poetry for builds and dependency management
- Do not delete input file on "Input file is empty" if "Delete input file" parameter is set.
- Better process termination when cancelling workflow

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

