"""Collect two fictional stations twice and export today's example partition.

Run with Python 3 and gbfs-archiver on PATH. All input comes from a temporary
HTTP server bound to loopback. Pass a new or empty directory for the output.
"""

import argparse
import json
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


def documents(observed, counts):
    feeds = ["station_information", "station_status"]
    stations = [
        {"station_id": "example-01", "name": "Example Library", "lat": 41.0, "lon": -88.0, "capacity": 10},
        {"station_id": "example-02", "name": "Example Square", "lat": 41.01, "lon": -88.01, "capacity": 8},
    ]
    status = [
        {
            "station_id": station["station_id"],
            "last_reported": observed,
            "num_bikes_available": bikes,
            "num_docks_available": station["capacity"] - bikes,
            "is_installed": 1,
            "is_renting": 1,
            "is_returning": 1,
        }
        for station, bikes in zip(stations, counts)
    ]
    data = {
        "gbfs": {"en": {"feeds": [{"name": feed, "url": feed + ".json"} for feed in feeds]}},
        "station_information": {"stations": stations},
        "station_status": {"stations": status},
    }
    return {
        f"/{name}.json": json.dumps({
            "version": "2.3", "ttl": 60, "last_updated": observed, "data": body,
        }).encode()
        for name, body in data.items()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", default="gbfs-archiver")
    args = parser.parse_args()
    if args.output.exists() and (not args.output.is_dir() or any(args.output.iterdir())):
        parser.error("choose a new or empty output directory")

    pages = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in pages:
                self.send_error(404)
                return
            content = pages[self.path]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

    with tempfile.TemporaryDirectory() as tmp, HTTPServer(("127.0.0.1", 0), Handler) as server:
        base = [args.binary, "--db", str(Path(tmp) / "sample.sqlite")]
        url = f"http://127.0.0.1:{server.server_port}/gbfs.json"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            now = int(time.time())
            for timestamp, counts in [(now - 60, [2, 3]), (now, [3, 4])]:
                pages = documents(timestamp, counts)
                subprocess.run([*base, "collect", "--system", "example", "--url", url], check=True)
        finally:
            server.shutdown()
            thread.join()
        subprocess.run([*base, "export", "--system", "example", "--batch-timezone", "America/Chicago",
                        "--output", str(args.output.resolve())], check=True)


if __name__ == "__main__":
    main()
