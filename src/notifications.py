"""Send an email when an Airflow pipeline run fails."""

import logging
import os
from html import escape


def notify_pipeline_failure(context) -> None:
    """Send one email when the DAG run fails and recipients are configured."""
    recipients = []
    for address in os.environ.get("PIPELINE_FAILURE_EMAIL_TO", "").split(","):
        address = address.strip()
        if address:
            recipients.append(address)
    if not recipients:
        logging.getLogger(__name__).info(
            "Pipeline failure email skipped because PIPELINE_FAILURE_EMAIL_TO is empty"
        )
        return

    from airflow.exceptions import AirflowNotFoundException
    from airflow.providers.smtp.hooks.smtp import SmtpHook
    from airflow.secrets.metastore import MetastoreBackend

    class CallbackSmtpHook(SmtpHook):
        @classmethod
        def get_connection(cls, conn_id):
            try:
                return super().get_connection(conn_id)
            except AirflowNotFoundException:
                # This DAG callback runs in the local DAG processor, which has metadata access.
                connection = MetastoreBackend().get_connection(conn_id)
                if connection is None:
                    raise
                return connection

    run = context["dag_run"]
    with CallbackSmtpHook(smtp_conn_id="smtp_default") as smtp:
        smtp.send_email_smtp(
            to=recipients,
            subject=f"PulseStream pipeline failed: {run.dag_id}",
            html_content=(
                f"<p>Airflow marked the pipeline <strong>{escape(run.dag_id)}</strong> "
                f"as failed.</p><p>Run ID: <code>{escape(run.run_id)}</code></p>"
                "<p>Open the failed run in Airflow to inspect the task logs.</p>"
            ),
        )
