from dagster import ScheduleDefinition

from .jobs import maintenance_job

maintenance_schedule = ScheduleDefinition(
    job=maintenance_job,
    cron_schedule="0 4 * * *",
    name="maintenance_daily_schedule",
)