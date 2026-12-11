"""shell launcher for runtime modules on custom images.

constraints:

  - posix sh only
  - python may live outside the image's path
  - the image must already carry the worker runtime and HIPS Sonic: a
    worker on HIPS installs nothing at start, since its network reaches
    only HIPS. build a custom image FROM one of HIPS's runtime images.

commands stay single-quote-free internally because the host parses
`dockerArgs` with a shell lexer and wraps the script in single quotes.
"""

_PYTHON_CANDIDATES = (
    "python3",
    "python",
    "/usr/local/bin/python3",
    "/usr/bin/python3",
    "/opt/conda/bin/python",
    "/opt/venv/bin/python",
    "/venv/bin/python",
    "/root/.venv/bin/python",
    "/app/.venv/bin/python",
    "/usr/local/bin/python",
)

# the worker runtime's module names, as its image carries them
_RUNTIME_MODULES = {
    "api": "runpod_sdk_runtime.bootstrap",
    "queue": "runpod_sdk_runtime.bootstrap",
}
_RUNTIME_PACKAGE = "runpod_sdk_runtime"
_SDK_PACKAGE = "hips_sonic"


def runtime_launcher(kind: str) -> str:
    """dockerArgs command that starts the runtime module a custom image carries."""
    try:
        module = _RUNTIME_MODULES[kind]
    except KeyError as exc:
        raise ValueError(f"unknown runtime kind: {kind}") from exc

    probes = " ".join(_PYTHON_CANDIDATES)
    script = (
        f'PY=""; '
        f"for c in {probes}; do "
        f'if command -v "$c" >/dev/null 2>&1; then PY="$c"; break; fi; '
        f"done; "
        f'if [ -z "$PY" ]; then '
        f'echo "[hips-sonic] FATAL: no python interpreter found in this image. "'
        f'"custom images must include python3." >&2; '
        f"exit 1; fi; "
        f"for m in {_RUNTIME_PACKAGE} {_SDK_PACKAGE}; do "
        f'if ! "$PY" -c "import $m" >/dev/null 2>&1; then '
        f'echo "[hips-sonic] FATAL: this image does not carry $m. "'
        f'"build custom images FROM a HIPS Sonic runtime image." >&2; '
        f"exit 1; fi; done; "
        f'exec "$PY" -m {module}'
    )
    return f"sh -c '{script}'"
