#!/usr/bin/env bash
set -euo pipefail

project_root="${PROJECT_ROOT:-/opt/cdc-warehouse-platform}"
export TZ=Asia/Shanghai
biz_dt="${1:-${BIZ_DT:-}}"
if [[ -z "${biz_dt}" ]]; then
  biz_dt="$(python3 -c 'from datetime import date, timedelta; print(date.today() - timedelta(days=1))')"
fi
mkdir -p "${project_root}/data/ops"
"${project_root}/deploy/run_job.sh" daily-merge "${biz_dt}" 2>&1 | tee -a "${project_root}/data/ops/spark_sql_merge.log"
"${project_root}/deploy/run_job.sh" layers "${biz_dt}" 2>&1 | tee -a "${project_root}/data/ops/spark_sql_layers.log"
