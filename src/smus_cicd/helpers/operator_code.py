"""Shared rules for MWAA Serverless operator code (`code` field).

Single source of truth for what a workflow's ``code`` may point at and which
bundle/S3 entries are build artifacts to skip, so the deploy path
(``commands.deploy``) and the dry-run path
(``commands.dry_run.checkers.workflow_checker``) cannot drift on the accepted
types or their error message.

Operator ``code`` must be a single file MWAA Serverless accepts as-is: a ``.py``
module, a ``.sh`` script, or a pre-built ``.zip`` archive. The CLI does not
repackage — multiple modules or third-party dependencies must be packaged into a
``.zip`` (files at the archive root) by the caller.
"""

from __future__ import annotations

import os
import string
from typing import Optional, Tuple

# Operator code file types MWAA Serverless accepts, uploaded as-is.
OPERATOR_CODE_EXTENSIONS: Tuple[str, ...] = (".py", ".sh", ".zip")


OPERATOR_FILES_DIR = "operatorFiles"
_SAFE_CHARS = frozenset(string.ascii_letters + string.digits + "-")


def operator_files_app_prefix(s3_prefix: str, application_name: str) -> str:
    """Return the application-scoped S3 folder for deployed operator code.

    Layout: ``{s3_prefix}operatorFiles/{application}/``. ``deploy`` writes
    ``<workflow>-<ts>/<filename>`` under it and ``destroy`` deletes exactly this
    folder. The application name is encoded injectively into one slash-free
    path segment: ``[A-Za-z0-9-]`` are kept and every other byte (including
    ``_``, ``.`` and ``/``) becomes ``_XX`` (uppercase hex of the UTF-8 byte).
    Distinct names therefore never share a folder (``My-App``, ``My.App`` and
    ``My_App`` stay different). The trailing ``/`` keeps
    ``operatorFiles/<app>-other/`` and ``operatorFiles/<app>x/`` out of a prefix
    match.
    """
    if not application_name:
        raise ValueError("application name is required to place operator code")
    safe_app = "".join(
        chr(b) if chr(b) in _SAFE_CHARS else f"_{b:02X}"
        for b in application_name.encode("utf-8")
    )
    return f"{s3_prefix}{OPERATOR_FILES_DIR}/{safe_app}/"


def is_code_artifact(path: str) -> bool:
    """Return True if a bundle/S3 path is a build artifact to skip.

    Compiled bytecode (``__pycache__``/``.pyc``) and JupyterLab checkpoint
    copies must never be treated as operator code.
    """
    return (
        "__pycache__/" in path or path.endswith(".pyc") or ".ipynb_checkpoints/" in path
    )


def code_ref_error(code_path: str) -> Optional[str]:
    """Validate a workflow ``code`` reference; return an error string or None.

    A valid reference names a single ``.py``/``.sh``/``.zip`` file. A directory
    (no extension) or any other extension is rejected — the caller must
    pre-package a ``.zip``. Returns ``None`` when the reference is acceptable.
    """
    ext = os.path.splitext(os.path.basename(str(code_path).rstrip("/")))[1].lower()
    if ext in OPERATOR_CODE_EXTENSIONS:
        return None
    return (
        f"operator code '{code_path}' must be a single .py/.sh file or a "
        f"pre-built .zip archive. To bundle multiple modules or third-party "
        f"dependencies, package them into a .zip (files at the archive root) "
        f"and point `code` at that .zip"
    )
