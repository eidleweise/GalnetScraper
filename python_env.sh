#!/usr/bin/env bash

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
USE_UV=false
VENV_PYTHON="$SCRIPT_DIR/.venv/bin/python"

setup_python_environment() {
    local recreate="${1:-false}"

    if command -v uv >/dev/null 2>&1; then
        USE_UV=true
    fi

    local python_command

    if [ "$recreate" = true ] || [ ! -x "$VENV_PYTHON" ] || ! "$VENV_PYTHON" -m pip --version >/dev/null 2>&1; then
        if [ "$USE_UV" = true ]; then
            uv venv --clear --force --seed "$SCRIPT_DIR/.venv" || return 1
        else
            if command -v python3 >/dev/null 2>&1; then
                python_command=python3
            elif command -v python >/dev/null 2>&1; then
                python_command=python
            else
                echo "Error: Python 3 is required but was not found." >&2
                return 1
            fi
            "$python_command" -m venv --clear "$SCRIPT_DIR/.venv" || return 1
        fi
    fi

    if [ "$USE_UV" = true ]; then
        uv pip install --python "$VENV_PYTHON" -r "$SCRIPT_DIR/requirements.txt"
    else
        "$VENV_PYTHON" -m pip install -r "$SCRIPT_DIR/requirements.txt"
    fi
}

run_python() {
    "$VENV_PYTHON" "$@"
}

ensure_playwright_browser() {
    run_python -m playwright install chromium
}
