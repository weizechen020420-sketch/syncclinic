"""Serve synthetic ticket pages over an unnamed local HTTP/1.1 socket pair."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
import json
import socket
from urllib.parse import urlencode

from replicator import Response


class LocalConnection(HTTPConnection):
    def connect(self):
        raise RuntimeError("This demo does not open network connections.")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        reply = self.server.dispatch(self.path)
        self.send_response(reply.status)
        self.send_header("Content-Length", str(len(reply.body)))
        self.send_header("Content-Type", "application/json")
        if reply.retry_after is not None:
            self.send_header("Retry-After", reply.retry_after)
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(reply.body)


def target(cursor):
    return "/v1/tickets?" + urlencode({"cursor": cursor})


def ticket(n, version=1, state=None):
    return dict(id=f"T{n:02d}", version=version,
                state=state or ("closed" if n % 3 == 0 else "open"))


class TicketAPI:
    def __init__(self, scenario):
        self.paths = []
        self.pages = {
            "start": ([ticket(i) for i in (1, 2, 3)], "p2"),
            "p2": ([ticket(i) for i in (4, 5, 6)], "p3"),
            "p3": ([ticket(i) for i in (7, 8, 9)], None),
        }
        self.faults = []
        if scenario == "throttle":
            self.faults = [Response(429, b"{}", "1"), Response(429, b"{}")]
        elif scenario == "restart":
            self.faults = [Response(503, b"{}")]
        elif scenario == "updates":
            self.pages["p2"] = ([ticket(1, 2, "closed"), ticket(2), ticket(4)], "p3")
            self.pages["p3"] = ([ticket(1), ticket(5), ticket(6)], None)
        elif scenario == "cycle":
            self.pages["p2"] = (self.pages["p2"][0], "start")
        elif scenario != "clean":
            raise ValueError("Unknown scenario.")

    def dispatch(self, path):
        self.paths.append(path)
        if path == target("p2") and self.faults:
            return self.faults.pop(0)
        for cursor, (rows, following) in self.pages.items():
            if path == target(cursor):
                data = json.dumps(dict(tickets=rows, next=following)).encode("utf-8")
                return Response(200, data)
        return Response(404, b"{}")

    def get(self, cursor):
        # Both messages are bounded by these tiny fixtures, so one thread
        # can send the request, serve it and read the response sequentially.
        client, peer = socket.socketpair()
        with client, peer:
            client.settimeout(2)
            peer.settimeout(2)
            conn = LocalConnection("fixture.invalid")
            conn.sock = client
            try:
                conn.request("GET", target(cursor), headers={"Connection": "close"})
                Handler(peer, ("local", 0), self)
                with conn.getresponse() as response:
                    return Response(response.status, response.read(65537),
                                    response.getheader("Retry-After"))
            finally:
                conn.close()
