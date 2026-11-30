#!/usr/bin/env bash
# Give the laptop pipeline user scoped permission to run dbt on Athena.
# Run in AWS CloudShell (account 057704056757). Safe to rerun: it replaces the same inline policy.
set -euo pipefail
export AWS_PAGER=""

aws iam put-user-policy \
  --user-name conrad_capstone_2026 \
  --policy-name capstone-dbt-athena \
  --policy-document file://laptop_dbt_athena_policy.json

echo "Attached policy capstone-dbt-athena to conrad_capstone_2026"