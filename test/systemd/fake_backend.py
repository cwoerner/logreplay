"""Minimal HTTP backend for the systemd test: answers 200 to every GET and
appends the raw request path, HTTP version and headers to a JSON-lines file."""
import http.server
import json
import sys


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(sys.argv[2], "a") as f:
            f.write(json.dumps({
                # The raw request line: http.server collapses a leading "//" in self.path.
                "path": self.requestline.split(" ")[1],
                "version": self.request_version,
                "headers": dict(self.headers),
            }) + "\n")
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
