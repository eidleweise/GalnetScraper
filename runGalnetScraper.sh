#!/bin/bash

# Navigate to the script's directory
cd "$(dirname "$0")"

RECREATE_VENV=false
if [ "${1:-}" = "--recreate-venv" ]; then
    RECREATE_VENV=true
    shift
fi

if [ "$#" -gt 0 ]; then
    echo "Usage: $0 [--recreate-venv]" >&2
    exit 2
fi

source ./python_env.sh

echo "Checking Python dependencies..."
setup_python_environment "$RECREATE_VENV" || exit 1

echo "Ensuring Playwright Chromium is installed..."
ensure_playwright_browser || exit 1

echo "Starting Galnet Scraper..."
run_python galnet_scraper.py
