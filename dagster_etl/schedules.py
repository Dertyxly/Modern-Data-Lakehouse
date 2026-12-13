from dagster import ScheduleDefinition

from .jobs import maintenance_job, orders_job

orders_schedule = ScheduleDefinition(
    job=orders_job,
    cron_schedule="*/5 * * * *",
    name="orders_daily_schedule",
)

maintenance_schedule = ScheduleDefinition(
    job=maintenance_job,
    cron_schedule="0 4 * * *",
    name="maintenance_daily_schedule",
)
