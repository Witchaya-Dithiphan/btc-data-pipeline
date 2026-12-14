"""Send a message to a chat webhook (Discord) when an Airflow task fails.

The webhook URL is a secret and comes from ALERT_WEBHOOK_URL in .env. Without it
nothing is sent. Try it from the project root:
    python -c "from pipeline.alert import send; send('test')"
"""
import os

import requests
from dotenv import load_dotenv


def send(message):
    """Post `message` to the webhook."""
    load_dotenv()
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        print("no webhook set, alert skipped")
        return
    try:
        response = requests.post(url, json={"content": message}, timeout=10)
        response.raise_for_status()  # requests does not raise on 4xx or 5xx by itself
    except requests.RequestException as error:
        # The error text contains the URL, so only its type and status are logged.
        status = getattr(error.response, "status_code", "")
        print(f"alert not sent: {type(error).__name__} {status}")
        return
    print("alert sent")


def notify_failure(context):
    """Airflow on_failure_callback: runs once a task has used up its retries."""
    ti = context["task_instance"]
    send(f"FAILED: {ti.dag_id}.{ti.task_id} run {context['run_id']}")
