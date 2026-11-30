#!/usr/bin/env bash
set -euo pipefail

# Creates the next version milestone(s) on GitHub after a release.
# Always creates the next patch milestone (v0.X.Y+1).
# When releasing a minor version (patch == 0), also creates the next minor
# milestone (v0.X+1.0) so both v0.2.1 and v0.3.0 exist after releasing v0.2.0.
#
# Usage: create-next-milestones.sh <VERSION>
#   VERSION — semver without the 'v' prefix, e.g. 0.1.9

VERSION="${1:?Usage: create-next-milestones.sh <VERSION> (e.g. 0.1.9)}"
REPO="${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"

IFS='.' read -r MAJOR MINOR PATCH <<< "${VERSION}"

milestones=("v${MAJOR}.${MINOR}.$((PATCH + 1))")
if [[ "${PATCH}" == "0" ]]; then
  milestones+=("v${MAJOR}.$((MINOR + 1)).0")
fi

existing_json=$(gh api "repos/${REPO}/milestones?state=all&per_page=100" 2>/dev/null || echo "[]")

for tag in "${milestones[@]}"; do
  existing=$(echo "$existing_json" | jq -r ".[] | select(.title == \"${tag}\") | .title // empty")
  if [[ -n "$existing" ]]; then
    echo "Milestone '${tag}' already exists — skipping."
  else
    gh api --method POST "repos/${REPO}/milestones" -f title="${tag}" --silent
    echo "Created milestone '${tag}'."
  fi
done
