import dagster as dg

from kpdw.archive import landing_archive, landing_archive_job, landing_archive_schedule


@dg.asset
def hello_kpdw(context: dg.AssetExecutionContext) -> str:
    """Test-Asset: prüft, ob Dagster im Podman-Container läuft."""
    context.log.info("Dagster läuft in Podman.")
    return "ok"


defs = dg.Definitions(
    assets=[hello_kpdw, landing_archive],
    jobs=[landing_archive_job],
    schedules=[landing_archive_schedule],
)
