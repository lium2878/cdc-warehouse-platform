# SpringBoot MySQL Platform

The management platform uses SpringBoot + Freemarker + MySQL.

## Tables

SQL files:

```text
platform/springboot-admin/src/main/resources/schema.sql
platform/springboot-admin/src/main/resources/data.sql
```

Core tables:

```text
table_metadata   MySQL table onboarding metadata
sync_task        SparkStreaming/SparkSQL task config
replay_record    Maxwell bootstrap/replay records
monitor_result   monitor result records
alert_record     alert records
```

## MySQL Init

```bash
mysql -uroot -proot < platform/springboot-admin/src/main/resources/schema.sql
mysql -uroot -proot < platform/springboot-admin/src/main/resources/data.sql
```

Or:

```bash
cd platform/springboot-admin
./init_mysql.sh
```

Run app:

```bash
cd platform/springboot-admin
mvn spring-boot:run
```

## Config

```text
platform/springboot-admin/src/main/resources/application.yml
```

Default:

```yaml
spring:
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/cdc_warehouse_admin
    username: root
    password: root
```

## Pages

```text
/             table metadata from MySQL
/tasks        sync_task from MySQL, task configuration and async execution history
/onboarding   async MySQL-to-Hive onboarding with status, log and cancellation
/replay       replay form, creates replay command and writes replay_record
/monitors     monitor_result from MySQL
/rules        sensitive_rule and special_value_rule from MySQL
```

If MySQL is unavailable, service layer returns demo data for metadata/tasks and
empty monitor rows, so pages still render.

## Onboarding Execution

`POST /onboarding` validates input, returns HTTP 202, then runs:

```text
read form input
  -> run python3 scripts/onboard_table.py
  -> generate metadata JSON
  -> generate ods_binlog DDL
  -> generate ods DDL
  -> register the per-table PySpark merge command
  -> generate DolphinScheduler task JSON
  -> transaction: upsert table_metadata + sync_task
  -> mark SUCCESS only after command and transaction both succeed
```

Invalid metadata returns HTTP 400. A duplicate active onboarding for the same
table returns HTTP 409. Post-processing failure marks the execution `FAILED`.

Long-running configured tasks are submitted to:

```text
TaskExecutionService
  -> task_execution PENDING record + task_execution_lock
  -> warehouseTaskExecutor
  -> CommandExecutorService
  -> data/task-executions/<date>/<execution-id>.log
```

The Tasks page refreshes status every five seconds. It supports live logs,
cancel, timeout, duplicate-run protection, and rerun. Short dashboard probes
still call `CommandExecutorService` synchronously.

Default working directory:

```yaml
warehouse:
  project-root: ../..
```
