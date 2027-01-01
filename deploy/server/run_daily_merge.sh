#!/usr/bin/env bash
set -euo pipefail

project_root="${PROJECT_ROOT:-/opt/cdc-warehouse-platform}"
biz_dt="${1:-${BIZ_DT:-}}"
if [[ -z "${biz_dt}" ]]; then
  biz_dt="$(cd "${project_root}" && python3 -c 'from warehouse.business_time import previous_business_day; print(previous_business_day())')"
fi
mkdir -p "${project_root}/data/ops"
"${project_root}/deploy/run_job.sh" daily-merge "${biz_dt}" 2>&1 | tee -a "${project_root}/data/ops/spark_sql_merge.log"
"${project_root}/deploy/run_job.sh" layers "${biz_dt}" 2>&1 | tee -a "${project_root}/data/ops/spark_sql_layers.log"
