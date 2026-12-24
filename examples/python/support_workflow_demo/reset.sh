#!/usr/bin/env bash
set -euo pipefail

# Optional extra CLI flags (for example: ./reset.sh --server http://localhost:8000)
KITARU=(uv run kitaru "$@")

echo "Checking Kitaru server connection..."
"${KITARU[@]}" status >/dev/null

echo "Resetting support workflow demo..."

if "${KITARU[@]}" experiment get support-policy-grounding >/dev/null 2>&1; then
  echo "Deleting experiment support-policy-grounding..."
  "${KITARU[@]}" experiment delete support-policy-grounding --force >/dev/null
fi

if "${KITARU[@]}" cohort get support-baseline >/dev/null 2>&1; then
  echo "Deleting cohort support-baseline..."
  "${KITARU[@]}" cohort delete support-baseline --force >/dev/null
fi

if "${KITARU[@]}" agent get support-resolver >/dev/null 2>&1; then
  echo "Deleting insights for support-resolver..."
  while true; do
    INSIGHT_IDS="$(
      "${KITARU[@]}" --output json insight list --agent support-resolver --size 100 \
        | uv run python -c 'import json, sys; print("\n".join(item["id"] for item in json.load(sys.stdin).get("items", [])))'
    )"
    [ -z "$INSIGHT_IDS" ] && break
    for insight_id in $INSIGHT_IDS; do
      "${KITARU[@]}" insight delete "$insight_id" --force >/dev/null
    done
  done

  echo "Deleting sessions for support-resolver..."
  while true; do
    SESSION_IDS="$(
      "${KITARU[@]}" --output json session list --agent support-resolver --size 100 \
        | uv run python -c 'import json, sys; print("\n".join(item["id"] for item in json.load(sys.stdin).get("items", [])))'
    )"
    [ -z "$SESSION_IDS" ] && break
    # shellcheck disable=SC2086
    "${KITARU[@]}" session delete $SESSION_IDS --force >/dev/null
  done

  echo "Deleting agent support-resolver..."
  "${KITARU[@]}" agent delete support-resolver --force >/dev/null
fi

echo "Reset complete."
echo ""
echo "Note: registered evaluator versions (such as policy-grounding@1) stay registered across resets."
echo "To restore the baseline state, re-run the agent register and session import steps in README.md."
