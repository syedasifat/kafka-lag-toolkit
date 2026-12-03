import argparse
import json
import sys
import threading
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from lagkit.lag import LagReader, render_prometheus


def _show(args: argparse.Namespace) -> int:
    reader = LagReader(args.bootstrap, args.group, args.topic)
    try:
        lags = reader.read()
    finally:
        reader.close()
    if args.json:
        print(json.dumps([asdict(p) for p in lags]))
        return 0
    print(f"{'PARTITION':>9}  {'COMMITTED':>10}  {'END':>10}  {'LAG':>8}  {'LAG_S':>8}")
    for p in lags:
        committed = "-" if p.committed is None else str(p.committed)
        lag_s = "-" if p.lag_s is None else f"{p.lag_s:.1f}"
        print(f"{p.partition:>9}  {committed:>10}  {p.end:>10}  {p.lag:>8}  {lag_s:>8}")
    print(f"{'TOTAL':>9}  {'':>10}  {'':>10}  {sum(p.lag for p in lags):>8}")
    return 0


def _serve(args: argparse.Namespace) -> int:
    reader = LagReader(args.bootstrap, args.group, args.topic)
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path != "/metrics":
                self.send_error(404)
                return
            try:
                with lock:
                    body = render_prometheus(args.group, args.topic, reader.read()).encode()
            except Exception as exc:  # the broker is down or slow: say so, do not serve 0
                self.send_error(503, explain=repr(exc))
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a) -> None:
            pass

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"serving http://{args.host}:{args.port}/metrics", file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        reader.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="klag", description="Kafka consumer group lag")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("show", "serve"):
        p = sub.add_parser(name)
        p.add_argument("--bootstrap", default="localhost:59092")
        p.add_argument("--group", required=True)
        p.add_argument("--topic", required=True)
        if name == "show":
            p.add_argument("--json", action="store_true")
        else:
            p.add_argument("--host", default="127.0.0.1")
            p.add_argument("--port", type=int, default=59108)
    args = ap.parse_args(argv)
    return _show(args) if args.cmd == "show" else _serve(args)


if __name__ == "__main__":
    raise SystemExit(main())
