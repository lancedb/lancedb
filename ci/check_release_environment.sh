#!/usr/bin/env bash
# Refuse to publish unless the GitHub environment is configured as designed.
# Referencing a missing environment would create it without any protection.
# Usage: ci/check_release_environment.sh <environment> <require-approval: true|false>
set -euo pipefail

name=${1:?pass the environment name}
approval=${2:?pass true if a second person must approve}
api="repos/lancedb/lancedb/environments/$name"

if ! environment=$(gh api "$api"); then
    echo "Create the $name environment before releasing" >&2
    exit 1
fi
if [[ "$approval" == true ]] && ! jq -e 'any(.protection_rules[];
    .type == "required_reviewers" and .prevent_self_review and (.reviewers | length > 0))' \
    >/dev/null <<<"$environment"; then
    echo "Require a reviewer other than the person who started the run on $name" >&2
    exit 1
fi
if ! jq -e '.deployment_branch_policy.custom_branch_policies == true' >/dev/null <<<"$environment" ||
    ! gh api "$api/deployment-branch-policies" | jq -e '
        (.branch_policies | length > 0) and
        all(.branch_policies[]; .type == "branch" and (.name == "main" or .name == "release/v*"))
    ' >/dev/null; then
    echo "Allow deployments to $name only from the main and release/v* branches" >&2
    exit 1
fi
