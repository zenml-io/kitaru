"""Local file writes shared by CLI commands."""

import os
import stat
import tempfile
from pathlib import Path

from kitaru.cli.output import CLIError


def check_writable_target(path: Path, *, force: bool, label: str) -> bool:
    """Refuse a target that is not a regular file, or exists without force.

    Args:
        path: File the command is about to write.
        force: Whether an existing file may be replaced.
        label: Name of the target in error messages.

    Returns:
        Whether the target already exists.

    Raises:
        CLIError: The target cannot be inspected, is not a regular file, or
            exists and force is not set.
    """
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    except OSError as error:
        raise CLIError(
            "invalid_arguments", f"Cannot inspect {label} {str(path)!r}: {error}"
        ) from error
    if not stat.S_ISREG(mode):
        raise CLIError(
            "invalid_arguments", f"{label} {str(path)!r} is not a regular file."
        )
    if not force:
        raise CLIError(
            "conflict",
            f"{label} {str(path)!r} already exists.",
            hint="Pass --force to overwrite this exact file.",
        )
    return True


def write_atomically(path: Path, content: bytes) -> None:
    """Replace a file with new content through a synced temporary file.

    Args:
        path: File to write.
        content: Bytes to write.
    """
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary_path = Path(temporary)
    try:
        with os.fdopen(descriptor, "wb") as file:
            file.write(content)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary_path, path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise
