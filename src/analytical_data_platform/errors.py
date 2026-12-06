"""Errors raised by pipeline jobs."""


class SourceStructureError(Exception):
    """Raised when a source file does not meet its structural contract."""

    def __init__(self, source_path: str, message: str) -> None:
        self.source_path = source_path
        self.message = message
        super().__init__(f"{source_path}: {message}")


class SilverInputError(Exception):
    """Raised when a bronze input cannot be transformed."""

    def __init__(self, source_path: str, message: str) -> None:
        self.source_path = source_path
        self.message = message
        super().__init__(f"{source_path}: {message}")


class GoldInputError(Exception):
    """Raised when a silver or warehouse input cannot be loaded."""

    def __init__(self, source_path: str, message: str) -> None:
        self.source_path = source_path
        self.message = message
        super().__init__(f"{source_path}: {message}")
