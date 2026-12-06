"""Daily transactions pipeline: validate file -> load clean transactions -> rebuild summary."""

import logging
from datetime import date, timedelta

import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.timetables.trigger import CronTriggerTimetable

from txn_pipeline import cleaning, config, warehouse

TZ = "Asia/Taipei"
log = logging.getLogger(__name__)


def to_data_date(data_interval_start: pendulum.DateTime) -> date:
    """Map a run's data interval start (D 00:30) to the file date D in UTC+8."""
    return data_interval_start.in_timezone(TZ).date()


def log_run(run_id: str, data_date: date, status: str, **stats) -> None:
    """Record one run in pipeline_run_log; a rerun overwrites its row."""
    row = pd.DataFrame([{"run_id": run_id, "data_date": data_date, "status": status, **stats}])
    warehouse.replace("pipeline_run_log", "run_id", run_id, row)


def on_failure(context: dict) -> None:
    """Alert on task failure: structured error log plus a failed row in pipeline_run_log."""
    ti, data_date = context["task_instance"], to_data_date(context["data_interval_start"])
    error = f"{ti.task_id}: {context.get('exception')}"
    log.error("PIPELINE FAILED | run_id=%s data_date=%s file=%s | %s | log=%s",
              context["run_id"], data_date, cleaning.source_path(data_date), error, ti.log_url)
    log_run(context["run_id"], data_date, "failed", error_message=error)


@dag(
    schedule=CronTriggerTimetable(
        "30 0 * * *",
        timezone=TZ,
        interval=timedelta(days=1),
    ),
    start_date=pendulum.datetime(2026, 6, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10),
                  "on_failure_callback": on_failure},
)
def daily_transactions():
    """Process transactions_D.csv, sent at D+1 00:00 and picked up by the run at D+1 00:30.

    The run triggered at D+1 00:30 covers the interval [D 00:30, D+1 00:30), so D is the
    data interval start (also the logical_date and run_id time, shown in UTC).
    """

    @task
    def validate_file(data_interval_start=None) -> None:
        """Fail without retry when the file breaks file-level rules."""
        try:
            cleaning.validate_file(cleaning.source_path(to_data_date(data_interval_start)))
        except cleaning.DataFileError as e:
            raise AirflowFailException(str(e)) from None

    @task
    def load_transactions(data_interval_start=None) -> dict:
        """Clean the file, write rejected rows and replace this data_date's transactions."""
        data_date = to_data_date(data_interval_start)
        valid, rejected = cleaning.clean(cleaning.source_path(data_date), data_date)
        cleaning.write_rejected(rejected, data_date)
        warehouse.replace("transactions", "data_date", data_date, valid)

        if len(rejected) / (len(valid) + len(rejected)) > config.REJECT_RATIO_WARN:
            log.warning("high reject ratio: %d rejected, %d loaded", len(rejected), len(valid))
        return {"loaded_rows": len(valid), "rejected_rows": len(rejected)}

    @task
    def build_daily_summary(stats: dict, data_interval_start=None, run_id=None) -> None:
        """Rebuild summaries of this data_date and of later loaded ones that read its rows.

        Later data_dates only exist on a rerun (e.g. a resent file); a daily run rebuilds one.
        """
        data_date = to_data_date(data_interval_start)
        for d in [data_date, *warehouse.later_data_dates(data_date)]:
            log.info("rebuilding summary for data_date %s", d)
            warehouse.rebuild_summary(d)
            warehouse.export_summary(d)
        log_run(run_id, data_date, "success", **stats)

    stats = load_transactions()
    validate_file() >> stats
    build_daily_summary(stats)


daily_transactions()
