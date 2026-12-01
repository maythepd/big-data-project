"""C4: producer cycles against the real API, with the API made unreachable for a while.

The outage is a DNS override in this process: the API host resolves to 192.0.2.1 (TEST-NET,
never answers), so every request hangs until its 30 s timeout, as when the API is down.

    Output: LAKE/reports/<run>/breaker.json (one entry per cycle and per API call)
    Run   : python src/chaos/breaker_live.py --run-id breaker_live_on --plan up:1,down:3,up:2
"""
import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import socket
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE

BLACKHOLE = "192.0.2.1"
SOURCES = {"openaq": ("api.openaq.org", "src.ingestion.openaq.producer", "OpenAQProducer"),
           "openweather": ("api.openweathermap.org", "src.ingestion.openweather.producer", "OpenWeatherProducer")}
API_HOST = None
api_down = False
_getaddrinfo = socket.getaddrinfo


def getaddrinfo(host, *args, **kwargs):
    return _getaddrinfo(BLACKHOLE if api_down and host == API_HOST else host, *args, **kwargs)


socket.getaddrinfo = getaddrinfo


def main():
    global api_down
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--source", choices=sorted(SOURCES), default="openaq")
    p.add_argument("--plan", default="up:1,down:3,up:2", help="api state:cycles, in order")
    p.add_argument("--gap", type=float, default=120, help="seconds between cycles (production: 600)")
    p.add_argument("--no-breaker", action="store_true", help="never open the breaker (the old behaviour)")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)

    global API_HOST
    import importlib
    API_HOST, module, cls = SOURCES[args.source]
    prod = getattr(importlib.import_module(module), cls)()
    if args.no_breaker:
        prod.breaker.failure_threshold = 10 ** 9
    t_start, calls = time.monotonic(), []
    api_get = prod.api.get

    def timed_get(url, **kwargs):
        t0 = time.monotonic()
        try:
            r = api_get(url, **kwargs)
            calls.append({"t": round(t0 - t_start, 1), "s": round(time.monotonic() - t0, 2), "ok": True})
            return r
        except Exception as exc:
            calls.append({"t": round(t0 - t_start, 1), "s": round(time.monotonic() - t0, 2), "ok": False,
                          "error": type(exc).__name__})
            raise

    prod.api.get = timed_get
    fetch, sent = prod.fetch, [0]

    def counted():
        for m in fetch():
            sent[0] += m is not None
            yield m

    prod.fetch = counted
    cycles, restored_at = [], None
    plan = [(s, int(n)) for s, n in (x.split(":") for x in args.plan.split(","))]
    for state, n in plan:
        for _ in range(n):
            if cycles:
                time.sleep(args.gap)
            if api_down and state == "up" and restored_at is None:
                restored_at = time.monotonic() - t_start
            api_down = state == "down"
            before, sent[0], n_calls = dict(prod.breaker.stats), 0, len(calls)
            t0 = time.monotonic()
            prod.run_once()
            cycles.append({"api": state, "start": round(t0 - t_start, 1),
                           "seconds": round(time.monotonic() - t0, 1), "readings": sent[0],
                           "breaker_after": prod.breaker.state,
                           "stats": {k: v - before.get(k, 0) for k, v in prod.breaker.stats.items()},
                           "api_calls": len(calls) - n_calls,
                           "api_calls_ok": sum(c["ok"] for c in calls[n_calls:])})
            logging.info("cycle %s", cycles[-1])
    first_ok = next((c["t"] for c in calls if restored_at is not None and c["ok"] and c["t"] >= restored_at), None)
    out = {"run_id": args.run_id, "args": vars(args), "stations": len(prod.stations),
           "breaker": {"failure_threshold": prod.breaker.failure_threshold, "reset_seconds": prod.breaker_reset},
           "cycles": cycles, "restored_at": restored_at,
           "recovery_seconds": round(first_ok - restored_at, 1) if first_ok is not None else None,
           "calls": calls, "finished_utc": datetime.now(timezone.utc).isoformat()}
    report = LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    (report / "breaker.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("cycles", "recovery_seconds")}, indent=2))


if __name__ == "__main__":
    main()
