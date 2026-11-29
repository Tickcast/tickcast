#!/usr/bin/env bash
# PreToolUse hook for Bash: blocks commands that publish or destroy history.
# Reads the tool call as JSON on stdin; exit code 2 blocks the call and shows
# stderr to Claude.
set -u

input=$(cat)

if command -v jq >/dev/null 2>&1; then
  command=$(printf '%s' "$input" | jq -r '.tool_input.command // empty')
else
  command=$input
fi

block() {
  echo "Blocked by .claude/hooks/validate-bash.sh: $1" >&2
  exit 2
}

case "$command" in
  *"git push"*"--force"* | *"git push"*" -f"*)
    block "force-pushing rewrites public history. Ask the user to run it themselves." ;;
  *"git push"*"--delete"* | *"git tag -d"* | *"git tag --delete"*)
    block "deleting remote branches or tags is left to the user." ;;
  *"cargo publish"*)
    block "publishing to crates.io is permanent. Ask the user to run it themselves." ;;
  *"gh release delete"* | *"gh repo delete"*)
    block "deleting releases or repositories is left to the user." ;;
esac

exit 0
