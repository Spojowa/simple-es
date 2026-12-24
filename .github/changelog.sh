#!/bin/sh
# Prints the section of one version from CHANGELOG.md, and fails if there is none.
set -eu
notes=$(awk -v version="$1" '
    /^## / { found = ($2 == version); next }
    found
' "$(dirname "$0")/../CHANGELOG.md")
if [ -z "$notes" ]; then
    echo "CHANGELOG.md has no section \"## $1\"" >&2
    exit 1
fi
printf '%s\n' "$notes"
