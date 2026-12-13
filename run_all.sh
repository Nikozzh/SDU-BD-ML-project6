#!/usr/bin/env bash
# Thin wrapper; the real runner is cross-platform: python -m scalebench.pipeline [--synth] [--from STEP]
set -euo pipefail
cd "$(dirname "$0")"
if [[ "${1:-}" == "synth" ]]; then exec python -m scalebench.pipeline --synth; fi
exec python -m scalebench.pipeline "$@"
