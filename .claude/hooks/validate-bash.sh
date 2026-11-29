#!/usr/bin/env bash
# PreToolUse hook for Bash: blocks commands that publish or destroy history.
# Reads the tool call as JSON on stdin; exit code 2 blocks the call and shows
# stderr to Claude.
#
# This is a guardrail against mistakes, not a security boundary: a shell
# command can be spelled in endless ways. It errs towards blocking, so a
# compound command that mixes `git push` with an unrelated `-f` flag is
# refused too; run the two separately.
set -u
set -f # no glob expansion while splitting the command into words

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

if [[ $command == *git*[[:space:]]push* ]]; then
  for word in $command; do
    case "$word" in
      --force | --force-with-lease* | --force-if-includes | --mirror | --prune | --delete)
        block "git push with $word rewrites or deletes remote history. Ask the user to run it themselves." ;;
      --*) ;;
      -*f* | -*d*)
        block "git push with $word forces or deletes. Ask the user to run it themselves." ;;
      +* | :*)
        block "the refspec $word force-updates or deletes a remote ref. Ask the user to run it themselves." ;;
    esac
  done
fi

case "$command" in
  *"git tag -d"* | *"git tag --delete"*)
    block "deleting tags is left to the user." ;;
  *"cargo publish"*)
    block "publishing to crates.io is permanent. Ask the user to run it themselves." ;;
  *"gh release delete"* | *"gh repo delete"*)
    block "deleting releases or repositories is left to the user." ;;
esac

exit 0
