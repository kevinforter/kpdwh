import dagster as dg

from kpdw.archive import landing_archive, landing_archive_job, landing_archive_schedule
from kpdw.lawinen_ausland import lawinen_ausland_assets, lawinen_ausland_job, lawinen_ausland_schedule
from kpdw.meteoschweiz import meteoschweiz_assets, meteoschweiz_job, meteoschweiz_schedule
from kpdw.motherduck import motherduck_after_dbt, motherduck_export_job, motherduck_marts
from kpdw.openmeteo import openmeteo_assets, openmeteo_job, openmeteo_schedule
from kpdw.restcountries import countries_landing, restcountries_job, restcountries_schedule
from kpdw.slf import slf_assets, slf_daily_job, slf_daily_schedule, slf_weekly_job, slf_weekly_schedule
from kpdw.transform import (
    dbt_resource,
    kpdw_dbt_assets,
    lawinen_ausland_dbt_after_raw,
    lawinen_ausland_dbt_job,
    lawinenunfaelle_dbt_after_upstream,
    lawinenunfaelle_dbt_job,
    meteoschweiz_dbt_after_raw,
    meteoschweiz_dbt_job,
    meteoschweiz_historical_backfill_job,
    openmeteo_dbt_after_raw,
    openmeteo_dbt_job,
    slf_dbt_after_raw,
    slf_dbt_job,
)


@dg.asset
def hello_kpdw(context: dg.AssetExecutionContext) -> str:
    """Test-Asset: prüft, ob Dagster im Container läuft."""
    context.log.info("Dagster läuft im Container.")
    return "ok"


defs = dg.Definitions(
    assets=[hello_kpdw, landing_archive, countries_landing, *meteoschweiz_assets, *slf_assets, *openmeteo_assets, *lawinen_ausland_assets, kpdw_dbt_assets, motherduck_marts],
    jobs=[
        landing_archive_job,
        restcountries_job,
        meteoschweiz_job,
        slf_daily_job,
        slf_weekly_job,
        meteoschweiz_dbt_job,
        slf_dbt_job,
        meteoschweiz_historical_backfill_job,
        openmeteo_job,
        openmeteo_dbt_job,
        lawinen_ausland_job,
        lawinen_ausland_dbt_job,
        lawinenunfaelle_dbt_job,
        motherduck_export_job,
    ],
    schedules=[
        landing_archive_schedule,
        restcountries_schedule,
        meteoschweiz_schedule,
        slf_daily_schedule,
        slf_weekly_schedule,
        openmeteo_schedule,
        lawinen_ausland_schedule,
    ],
    sensors=[
        meteoschweiz_dbt_after_raw, slf_dbt_after_raw, openmeteo_dbt_after_raw, lawinen_ausland_dbt_after_raw,
        lawinenunfaelle_dbt_after_upstream, motherduck_after_dbt,
    ],
    resources={"dbt": dbt_resource},
)
