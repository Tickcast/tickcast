#!/usr/bin/env bash
# PostToolUse hook for Edit/Write: formats the Rust file that was just changed.
# Never blocks: formatting problems are reported by CI, not by this hook.
set -u

input=$(cat)
command -v jq >/dev/null 2>&1 || exit 0
command -v rustfmt >/dev/null 2>&1 || exit 0

file=$(printf '%s' "$input" | jq -r '.tool_input.file_path // empty')
case "$file" in
  *.rs) [ -f "$file" ] && rustfmt --edition 2021 "$file" >/dev/null 2>&1 ;;
esac

exit 0
