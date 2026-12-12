"""Small read-only HTTP service that hands MT5 price bars to the pipeline.

Run on Windows from the project root:  python -m pipeline.mt5_service
Needed because the MetaTrader5 library only works on Windows, while Airflow
runs in a Linux container and has to ask for the data over HTTP.

GET /health  -> the service is up
GET /rates   -> the latest closed H1 bars as JSON, 503 if MT5 cannot provide them
"""
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pipeline.extract_mt5 import extract_from_mt5

from dotenv import load_dotenv

load_dotenv()

class Handler(BaseHTTPRequestHandler):
    # Called for every GET request.
    def do_GET(self):
        if self.path == "/health":
            # Does not touch MT5: it only says this process is alive.
            self.send_response(200)
            self.send_header("Content-type","application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"status":"ok"}).encode())
        elif self.path == "/rates":
            try:
                # Fetch before sending the status, so a failure is never reported as 200.
                df = extract_from_mt5()
                df = df.to_json(orient="records", date_format="iso")
                self.send_response(200)
                self.send_header("Content-type", "application/json")
                self.end_headers()
                self.wfile.write(df.encode())
            # extract_from_mt5 raises SystemExit; uncaught, it would stop the whole server.
            except SystemExit as e:
                self.send_error(503)
                return

        else:
            self.send_error(404)

# Host and port come from .env. Keep the host on 127.0.0.1: there is no authentication.
address = (os.environ["MT5_SERVICE_HOST"], int(os.environ["MT5_SERVICE_PORT"]))
HTTPServer(address, Handler).serve_forever()
