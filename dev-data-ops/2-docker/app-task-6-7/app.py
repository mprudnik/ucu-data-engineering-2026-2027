"""Two containers talk to each other: through a shared file (volume) or over the network.

Usage:
    python app.py sender   file    # writes messages to /data/messages.log
    python app.py receiver file    # reads messages from /data/messages.log
    python app.py receiver net     # HTTP server on port 8000
    python app.py sender   net     # POSTs messages to http://receiver:8000

Settings (environment variables):
    DATA_FILE      default /data/messages.log
    RECEIVER_URL   default http://receiver:8000
    PORT           default 8000
    INTERVAL       seconds between messages, default 2
"""

import os
import signal
import socket
import sys
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = socket.gethostname()  # container ID, shows which container is talking
DATA_FILE = os.environ.get("DATA_FILE", "/data/messages.log")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://receiver:8000")
PORT = int(os.environ.get("PORT", "8000"))
INTERVAL = float(os.environ.get("INTERVAL", "2"))


def log(text):
    print(f"[{time.strftime('%H:%M:%S')}] [{HOST}] {text}", flush=True)


# ---------- file mode ----------

def send_file():
    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    n = 0
    while True:
        n += 1
        msg = f"#{n} from {HOST}"
        with open(DATA_FILE, "a") as f:
            f.write(msg + "\n")
        log(f"wrote: {msg}")
        time.sleep(INTERVAL)


def receive_file():
    log(f"waiting for {DATA_FILE} ...")
    while not os.path.exists(DATA_FILE):
        time.sleep(0.5)
    with open(DATA_FILE) as f:
        while True:
            line = f.readline()
            if line:
                log(f"read: {line.strip()}")
            else:
                time.sleep(0.5)


# ---------- net mode ----------

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        size = int(self.headers.get("Content-Length", 0))
        msg = self.rfile.read(size).decode()
        log(f"got from {self.client_address[0]}: {msg}")
        self.send_response(200)
        self.end_headers()
        self.wfile.write(f"ok from {HOST}".encode())

    def log_message(self, *args):  # hide default access log
        pass


def receive_net():
    log(f"listening on port {PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


def send_net():
    n = 0
    while True:
        n += 1
        msg = f"#{n} from {HOST}"
        try:
            req = urllib.request.Request(RECEIVER_URL, data=msg.encode(), method="POST")
            with urllib.request.urlopen(req, timeout=3) as resp:
                log(f"sent: {msg} -> reply: {resp.read().decode()}")
        except OSError as e:
            log(f"cannot reach {RECEIVER_URL}: {e}")
        time.sleep(INTERVAL)


# ---------- main ----------

ACTIONS = {
    ("sender", "file"): send_file,
    ("receiver", "file"): receive_file,
    ("sender", "net"): send_net,
    ("receiver", "net"): receive_net,
}


def main():
    # stop fast on `docker stop` (SIGTERM), exit code 0
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    if len(sys.argv) != 3 or tuple(sys.argv[1:]) not in ACTIONS:
        print(__doc__)
        sys.exit(1)

    role, mode = sys.argv[1:]
    log(f"start: role={role}, mode={mode}")
    try:
        ACTIONS[(role, mode)]()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
