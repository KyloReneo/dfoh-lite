"""Actionable pipeline failures."""


class PipelineError(RuntimeError):
    """An input, parser, or dataset failed validation."""


class DownloadError(PipelineError):
    """A source could not be downloaded or verified."""


class ParserUnavailable(PipelineError):
    """Install a supported parser or configure its executable."""
