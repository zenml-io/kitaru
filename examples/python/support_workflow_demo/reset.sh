#!/usr/bin/env bash
set -e

echo "🧹 Resetting support workflow demo..."

# Delete all sessions with the tag
echo "Deleting sessions..."
uv run kitaru session delete --tag support-baseline --yes 2>/dev/null || true

# Delete the agent
echo "Deleting agent..."
uv run kitaru agent delete support-resolver --yes 2>/dev/null || true

echo "✓ Reset complete!"
echo ""
echo "To restore baseline state, re-run:"
echo "  1. uv run kitaru agent register ... (see README.md step 5)"
echo "  2. uv run kitaru session import ... (see README.md step 7)"
