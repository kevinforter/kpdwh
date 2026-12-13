import dagster as dg

from kpdw.archive import landing_archive, landing_archive_job, landing_archive_schedule
from kpdw.meteoschweiz import meteoschweiz_assets, meteoschweiz_job, meteoschweiz_schedule
from kpdw.restcountries import countries_landing, restcountries_job, restcountries_schedule


@dg.asset
def hello_kpdw(context: dg.AssetExecutionContext) -> str:
    """Test-Asset: prüft, ob Dagster im Container läuft."""
    context.log.info("Dagster läuft im Container.")
    return "ok"


defs = dg.Definitions(
    assets=[hello_kpdw, landing_archive, countries_landing, *meteoschweiz_assets],
    jobs=[landing_archive_job, restcountries_job, meteoschweiz_job],
    schedules=[landing_archive_schedule, restcountries_schedule, meteoschweiz_schedule],
)
