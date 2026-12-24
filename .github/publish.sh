#!/usr/bin/env bash
set -euo pipefail

branch=${GITHUB_REF_NAME:?missing branch}
message=$1
shift
git config user.name gx288
git config user.email gx288@users.noreply.github.com
git add -- "$@"
if git diff --cached --quiet; then
  echo "No changes to publish"
  exit 0
fi
git commit -m "$message"

# Another writer may advance the branch even after checkout or pull.
for attempt in 1 2 3 4 5; do
  if git pull --rebase --autostash origin "$branch"; then
    if git push origin "HEAD:refs/heads/$branch"; then
      exit 0
    fi
  elif [[ -d $(git rev-parse --git-path rebase-merge) || -d $(git rev-parse --git-path rebase-apply) ]]; then
    git rebase --abort
    echo "::error::Conflicting edits. Rerun the scraper from the latest branch."
    exit 1
  fi
  if (( attempt < 5 )); then
    sleep $((attempt * 5))
  fi
done
echo "::error::Could not publish after five attempts"
exit 1
