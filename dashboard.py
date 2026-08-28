#!/usr/bin/env python
# =============================================================================
# dashboard.py — live web dashboard for the classified-tweets stream.
#
# Consumes the SAME topic Part B's monitor reads (`classified-tweets`) and pushes
# every Contract-5 message to the browser over Server-Sent Events, so you can watch
# the feed and the sentiment split move in real time.
#
# Read-only: it consumes with a fresh random group id and never commits offsets,
# so it cannot disturb Part B's monitor or Part C's queries. Run it alongside them.
#
#   python dashboard.py                    # live, from now on
#   python dashboard.py --from-beginning   # live, replaying what is already on the topic
#   python dashboard.py --demo             # synthetic feed, no Kafka needed
#   python dashboard.py --port 7070
#
# Stdlib HTTP only (no Flask/FastAPI) plus confluent_kafka, which the VM already has.
# =============================================================================

import argparse
import json
import os
import queue
import random
import re
import signal
import sys
import threading
import time
from collections import deque, OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---------------------------------------------------------------------------
# Contract 6 defaults — same values as the notebooks' config cell.
# ---------------------------------------------------------------------------
DEFAULT_BROKER = "localhost:9092"
DEFAULT_TOPIC = "classified-tweets"
DEFAULT_WINDOW_MS = 60_000
FEED_MAX = 120          # tweets kept for the scrolling feed
WINDOWS_MAX = 12        # tumbling windows kept for the bar chart
RATE_SECONDS = 90       # seconds of throughput history for the sparkline

CONTRACT5_KEYS = {"id", "ts", "text", "keyword", "prediction"}


# ---------------------------------------------------------------------------
# Rolling state, shared between the ingest thread and the HTTP threads.
# ---------------------------------------------------------------------------
class State:
    def __init__(self, window_ms):
        self.lock = threading.Lock()
        self.window_ms = window_ms
        self.feed = deque(maxlen=FEED_MAX)
        # Windows and throughput are kept BROKEN DOWN BY KEYWORD so the browser can
        # filter to one keyword without the server having to re-aggregate.
        self.windows = OrderedDict()          # win_start_ms -> {keyword: {"total","pos"}}
        self.keywords = {}                    # keyword -> {"total","pos"}
        self.rate = deque(maxlen=RATE_SECONDS)  # (second, {keyword: count})
        self.total = 0
        self.positive = 0
        self.started = time.time()
        self.source = "waiting"
        self.connected = False
        self.last_msg_at = None
        self.malformed = 0

    def ingest(self, m):
        """Fold one Contract-5 message into the rolling state. Returns the feed item."""
        if not isinstance(m, dict) or set(m.keys()) != CONTRACT5_KEYS:
            with self.lock:
                self.malformed += 1
            return None
        try:
            ts = int(m["ts"])
            pred = float(m["prediction"])
            kw = str(m["keyword"])
            text = str(m["text"])
            tid = int(m["id"])
        except (TypeError, ValueError):
            with self.lock:
                self.malformed += 1
            return None

        is_pos = pred >= 0.5
        win = (ts // self.window_ms) * self.window_ms
        sec = int(time.time())

        with self.lock:
            self.total += 1
            self.positive += 1 if is_pos else 0
            self.last_msg_at = time.time()

            w = self.windows.setdefault(win, {}).setdefault(kw, {"total": 0, "pos": 0})
            w["total"] += 1
            w["pos"] += 1 if is_pos else 0
            # Evict by window TIME, not insertion order: replayed or late-arriving
            # messages create windows out of order, and popitem(last=False) would
            # drop whichever window happened to be seen first.
            while len(self.windows) > WINDOWS_MAX:
                del self.windows[min(self.windows)]

            k = self.keywords.setdefault(kw, {"total": 0, "pos": 0})
            k["total"] += 1
            k["pos"] += 1 if is_pos else 0

            if self.rate and self.rate[-1][0] == sec:
                self.rate[-1][1][kw] = self.rate[-1][1].get(kw, 0) + 1
            else:
                self.rate.append((sec, {kw: 1}))

            item = {"id": tid, "ts": ts, "text": text, "keyword": kw,
                    "prediction": pred, "positive": is_pos}
            self.feed.append(item)
        return item

    def snapshot(self):
        now_sec = int(time.time())
        with self.lock:
            # Always chronological — the x axis is time, so unsorted keys would
            # draw the bars in the order they were first seen.
            windows = [{"start": s, "by": {k: dict(v) for k, v in by.items()}}
                       for s, by in sorted(self.windows.items())]
            keywords = [{"keyword": k, "total": v["total"], "pos": v["pos"]}
                        for k, v in sorted(self.keywords.items(),
                                           key=lambda kv: -kv[1]["total"])]
            rate_map = {s: d for s, d in self.rate}
            # Fill gaps so idle seconds read as zero rather than vanishing.
            rate = [{"t": s, "by": rate_map.get(s, {})}
                    for s in range(now_sec - RATE_SECONDS + 1, now_sec + 1)]
            return {
                "total": self.total,
                "positive": self.positive,
                "negative": self.total - self.positive,
                "windows": windows,
                "keywords": keywords,
                "rate": rate,
                "windowMs": self.window_ms,
                "source": self.source,
                "connected": self.connected,
                "malformed": self.malformed,
                "uptime": int(time.time() - self.started),
                "idle": (None if self.last_msg_at is None
                         else round(time.time() - self.last_msg_at, 1)),
            }

    def feed_items(self, n=40):
        with self.lock:
            return list(self.feed)[-n:]


# ---------------------------------------------------------------------------
# Fan-out to connected browsers.
# ---------------------------------------------------------------------------
class Hub:
    def __init__(self):
        self.lock = threading.Lock()
        self.clients = []

    def subscribe(self):
        q = queue.Queue(maxsize=500)
        with self.lock:
            self.clients.append(q)
        return q

    def unsubscribe(self, q):
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)

    def broadcast(self, payload):
        dead = []
        with self.lock:
            targets = list(self.clients)
        for q in targets:
            try:
                q.put_nowait(payload)
            except queue.Full:
                dead.append(q)      # a browser that stopped reading; drop it
        for q in dead:
            self.unsubscribe(q)


STATE = None
HUB = Hub()
RUNNING = threading.Event()
RUNNING.set()


# ---------------------------------------------------------------------------
# Ingest — real Kafka.
# ---------------------------------------------------------------------------
def kafka_loop(broker, topic, from_beginning):
    from confluent_kafka import Consumer

    conf = {
        "bootstrap.servers": broker,
        # Unique group + no commits: this dashboard is a passive observer and
        # cannot move any offset Part B's monitor depends on.
        "group.id": "dashboard-%d-%d" % (int(time.time()), random.randint(0, 9999)),
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    consumer.subscribe([topic])
    STATE.source = "kafka:%s/%s" % (broker, topic)
    print("[ingest] consuming %s from %s (%s)"
          % (topic, broker, "earliest" if from_beginning else "latest"))

    try:
        while RUNNING.is_set():
            msg = consumer.poll(0.5)
            if msg is None:
                STATE.connected = True      # poll returned cleanly => broker reachable
                continue
            if msg.error():
                print("[ingest] %s" % msg.error())
                continue
            STATE.connected = True
            try:
                payload = json.loads(msg.value().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                STATE.malformed += 1
                continue
            item = STATE.ingest(payload)
            if item:
                HUB.broadcast({"type": "tweet", "tweet": item})
    finally:
        consumer.close()
        print("[ingest] consumer closed")


# ---------------------------------------------------------------------------
# Ingest — synthetic. Clearly labelled in the UI; never mistake it for real data.
# ---------------------------------------------------------------------------
DEMO_POS = [
    "just finished work and the weather is amazing", "i love my work today so happy",
    "great day at work everything went right", "best coffee before work honestly",
    "new job starts monday and i cannot wait", "school was actually fun today",
    "so proud of my team at work right now", "finally finished that project at work",
    "feeling grateful for my friends today", "wonderful morning run before work",
]
DEMO_NEG = [
    "work was terrible today i am exhausted", "i hate my work so much right now",
    "another late night at work again", "worst day at work in months",
    "so tired of school and everything else", "lost my keys before work great",
    "traffic on the way to work was awful", "my boss ruined my whole day at work",
    "feeling sick and still have to work", "school is so stressful lately",
]
DEMO_USERS = ["mia_r", "jdoe88", "sunnyleaf", "quietstorm", "arun_k",
              "petra.v", "notacat", "lowbattery", "tomjones", "greenfig"]


def demo_loop(rate, keywords):
    STATE.source = "demo (synthetic — not from Kafka)"
    STATE.connected = True
    print("[ingest] DEMO mode: generating ~%d msg/s, no Kafka involved" % rate)
    tid = 1
    while RUNNING.is_set():
        started = time.time()
        for _ in range(rate):
            if not RUNNING.is_set():
                break
            # Sentiment140 is ~50/50; nudge slightly positive so the chart moves.
            positive = random.random() < 0.53
            text = random.choice(DEMO_POS if positive else DEMO_NEG)
            matched = [k for k in keywords
                       if re.search(r"\b" + re.escape(k) + r"\b", text)]
            if not matched:
                continue     # Part C only forwards keyword matches (Contract 5)
            for kw in matched:
                item = STATE.ingest({
                    "id": tid, "ts": int(time.time() * 1000), "text": text,
                    "keyword": kw, "prediction": 1.0 if positive else 0.0,
                })
                if item:
                    HUB.broadcast({"type": "tweet", "tweet": item})
            tid += 1
            time.sleep(max(0.0, 1.0 / rate * random.uniform(0.4, 1.6)))
        elapsed = time.time() - started
        if elapsed < 1.0:
            time.sleep(1.0 - elapsed)


def stats_loop():
    """Push an aggregate snapshot once a second — charts redraw from this."""
    while RUNNING.is_set():
        HUB.broadcast({"type": "stats", "stats": STATE.snapshot()})
        time.sleep(1.0)


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass    # keep the console clean; ingest prints what matters

    def _send(self, code, ctype, body):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/":
            self._send(200, "text/html; charset=utf-8", PAGE.encode("utf-8"))
        elif path == "/api/state":
            body = json.dumps({"stats": STATE.snapshot(),
                               "feed": STATE.feed_items()}).encode("utf-8")
            self._send(200, "application/json", body)
        elif path == "/events":
            self.stream_events()
        else:
            self._send(404, "text/plain; charset=utf-8", b"not found")

    def stream_events(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q = HUB.subscribe()
        try:
            # Prime the new client with everything we already know.
            hello = {"type": "hello", "stats": STATE.snapshot(),
                     "feed": STATE.feed_items()}
            self.wfile.write(b"data: " + json.dumps(hello).encode("utf-8") + b"\n\n")
            self.wfile.flush()
            while RUNNING.is_set():
                try:
                    payload = q.get(timeout=10)
                except queue.Empty:
                    self.wfile.write(b": keep-alive\n\n")   # stop proxies idling us out
                    self.wfile.flush()
                    continue
                self.wfile.write(b"data: " + json.dumps(payload).encode("utf-8") + b"\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass        # browser navigated away
        finally:
            HUB.unsubscribe(q)


# ---------------------------------------------------------------------------
# The page. Colors are the validated diverging pair: blue = positive,
# red = negative (green/red fails colorblind separation; blue/red clears it
# with OKLab CVD dE 21.6 light / 19.2 dark). Every sentiment mark also carries
# a text label, so color never carries meaning alone.
# ---------------------------------------------------------------------------
PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Live sentiment stream</title>
<style>
  :root {
    color-scheme: light;
    --surface-1:      #fcfcfb;
    --surface-2:      #ffffff;
    --surface-sunken: #f4f3f0;
    --text-primary:   #0b0b0b;
    --text-secondary: #52514e;
    --text-muted:     #77756f;
    --rule:           #e2e0da;
    --pos:            #2a78d6;
    --neg:            #e34948;
    --neutral-mid:    #f0efec;
    --good:           #0ca30c;
    --critical:       #d03b3b;
  }
  @media (prefers-color-scheme: dark) {
    :root:where(:not([data-theme="light"])) {
      color-scheme: dark;
      --surface-1:      #1a1a19;
      --surface-2:      #232322;
      --surface-sunken: #141413;
      --text-primary:   #ffffff;
      --text-secondary: #c3c2b7;
      --text-muted:     #93918a;
      --rule:           #34342f;
      --pos:            #3987e5;
      --neg:            #e66767;
      --neutral-mid:    #383835;
      --good:           #0ca30c;
      --critical:       #d03b3b;
    }
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; background: var(--surface-1); color: var(--text-primary);
    font: 15px/1.55 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    -webkit-font-smoothing: antialiased;
  }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace; }
  .num  { font-variant-numeric: tabular-nums; }

  header {
    display: flex; align-items: center; gap: 1rem; flex-wrap: wrap;
    padding: 0.9rem 1.25rem; border-bottom: 1px solid var(--rule);
    background: var(--surface-2); position: sticky; top: 0; z-index: 5;
  }
  h1 { font-size: 1rem; margin: 0; font-weight: 650; letter-spacing: -0.01em; }
  .src { font-size: 0.78rem; color: var(--text-muted); }
  .spacer { flex: 1; }

  .status { display: inline-flex; align-items: center; gap: 0.4rem; font-size: 0.78rem; color: var(--text-secondary); }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--text-muted); flex: none; }
  .dot.live { background: var(--good); }
  .dot.down { background: var(--critical); }

  .demo-banner {
    background: var(--neutral-mid); border-bottom: 1px solid var(--rule);
    padding: 0.5rem 1.25rem; font-size: 0.82rem; color: var(--text-secondary);
  }
  .demo-banner strong { color: var(--text-primary); }

  main { padding: 1.25rem; display: grid; gap: 1rem; max-width: 1500px; margin: 0 auto; }
  .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 1rem; }
  .cols { display: grid; grid-template-columns: minmax(340px, 1fr) minmax(420px, 1.35fr); gap: 1rem; align-items: start; }
  @media (max-width: 900px) { .cols { grid-template-columns: 1fr; } }

  .card {
    background: var(--surface-2); border: 1px solid var(--rule);
    border-radius: 10px; padding: 1rem 1.1rem;
  }
  .card h2 {
    font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.09em;
    color: var(--text-muted); margin: 0 0 0.75rem; font-weight: 650;
  }
  .card-head { display: flex; align-items: baseline; gap: 0.75rem; margin-bottom: 0.75rem; }
  .card-head h2 { margin: 0; }

  .tile .v { font-size: 2rem; font-weight: 640; letter-spacing: -0.02em; line-height: 1.1; }
  .tile .sub { font-size: 0.78rem; color: var(--text-muted); margin-top: 0.15rem; }

  .split { display: flex; height: 8px; border-radius: 4px; overflow: hidden; gap: 2px; margin-top: 0.7rem; background: var(--neutral-mid); }
  .split i { display: block; height: 100%; }
  .split .p { background: var(--pos); border-radius: 4px 0 0 4px; }
  .split .n { background: var(--neg); border-radius: 0 4px 4px 0; }

  .legend { display: flex; gap: 1rem; font-size: 0.78rem; color: var(--text-secondary); }
  .legend span { display: inline-flex; align-items: center; gap: 0.35rem; }
  .sw { width: 10px; height: 10px; border-radius: 2px; flex: none; }
  .sw.p { background: var(--pos); } .sw.n { background: var(--neg); }

  .btn {
    font: inherit; font-size: 0.76rem; padding: 0.2rem 0.6rem; cursor: pointer;
    background: var(--surface-1); color: var(--text-secondary);
    border: 1px solid var(--rule); border-radius: 5px;
  }
  .btn:hover { color: var(--text-primary); }
  .btn[aria-pressed="true"] { background: var(--surface-sunken); color: var(--text-primary); }

  #feed { list-style: none; margin: 0; padding: 0; max-height: 620px; overflow-y: auto; display: flex; flex-direction: column; gap: 0.5rem; }
  #feed li {
    display: grid; grid-template-columns: 3px 1fr; gap: 0.7rem;
    background: var(--surface-1); border: 1px solid var(--rule); border-radius: 7px;
    overflow: hidden; animation: in 260ms ease-out;
    flex: none;   /* the feed is a scrolling flex column: without this the items
                     shrink to fit max-height and the text collapses to nothing */
  }
  @keyframes in { from { opacity: 0; transform: translateY(-5px); } to { opacity: 1; transform: none; } }
  @media (prefers-reduced-motion: reduce) { #feed li { animation: none; } }
  .rail { background: var(--text-muted); }
  .rail.p { background: var(--pos); } .rail.n { background: var(--neg); }
  .body { padding: 0.55rem 0.7rem 0.6rem 0; min-width: 0; }
  .meta { display: flex; align-items: center; gap: 0.5rem; font-size: 0.72rem; color: var(--text-muted); margin-bottom: 0.2rem; flex-wrap: wrap; }
  .tag { font-size: 0.66rem; font-weight: 700; letter-spacing: 0.05em; padding: 0.05rem 0.35rem; border-radius: 3px; border: 1px solid currentColor; }
  .tag.p { color: var(--pos); } .tag.n { color: var(--neg); }
  .kw { background: var(--surface-sunken); border-radius: 3px; padding: 0.05rem 0.35rem; }
  .txt { font-size: 0.88rem; color: var(--text-primary); overflow-wrap: anywhere; }

  table { border-collapse: collapse; width: 100%; font-size: 0.84rem; }
  th, td { text-align: left; padding: 0.35rem 0.5rem; border-bottom: 1px solid var(--rule); }
  th { font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.07em; color: var(--text-muted); font-weight: 650; }
  td.r, th.r { text-align: right; }
  tbody tr:last-child td { border-bottom: none; }

  .chartwrap { overflow-x: auto; }
  svg { display: block; max-width: 100%; height: auto; }
  .grid line { stroke: var(--rule); stroke-width: 1; }
  .axis { fill: var(--text-muted); font-size: 10px; }
  .dlabel { fill: var(--text-secondary); font-size: 10.5px; font-weight: 600; }
  .bar-hit { fill: transparent; cursor: pointer; }
  .bar-hit:hover + .bar-hi, .bar-hit:focus-visible + .bar-hi { opacity: 1; }
  .bar-hi { fill: var(--text-primary); opacity: 0; pointer-events: none; }
  .empty { color: var(--text-muted); font-size: 0.84rem; padding: 1.5rem 0; text-align: center; }
  .tip {
    position: fixed; pointer-events: none; z-index: 20; opacity: 0;
    background: var(--surface-2); border: 1px solid var(--rule); border-radius: 6px;
    padding: 0.4rem 0.55rem; font-size: 0.76rem; box-shadow: 0 4px 14px rgba(0,0,0,0.13);
    transition: opacity 100ms;
  }
  .tip b { font-weight: 650; }
  :focus-visible { outline: 2px solid var(--pos); outline-offset: 2px; }

  /* filters sit in one row above the charts they act on */
  .filterbar { display: flex; align-items: center; gap: 0.75rem; flex-wrap: wrap; padding: 0.7rem 1.1rem; }
  .flabel { font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.09em; color: var(--text-muted); font-weight: 650; }
  .chips { display: flex; gap: 0.4rem; flex-wrap: wrap; }
  .chip {
    font: inherit; font-size: 0.8rem; padding: 0.15rem 0.65rem; cursor: pointer;
    background: var(--surface-1); color: var(--text-secondary);
    border: 1px solid var(--rule); border-radius: 999px;
  }
  .chip:hover { color: var(--text-primary); }
  .chip[aria-pressed="true"] {
    background: var(--pos); border-color: var(--pos); color: #fff; font-weight: 600;
  }
  .chip .n { opacity: 0.75; font-variant-numeric: tabular-nums; margin-left: 0.3rem; }
  .fnote { font-size: 0.78rem; color: var(--text-muted); }
</style>
</head>
<body>

<header>
  <h1>Live sentiment stream</h1>
  <span class="src mono" id="src">connecting…</span>
  <span class="spacer"></span>
  <span class="status"><span class="dot" id="dot"></span><span id="statusText">connecting</span></span>
</header>
<div class="demo-banner" id="demoBanner" hidden>
  <strong>Demo mode.</strong> These messages are generated locally to exercise the dashboard —
  they are not coming from Kafka and are not model predictions.
</div>

<main>
  <section class="tiles">
    <div class="card tile">
      <h2>Classified</h2>
      <div class="v num" id="tTotal">0</div>
      <div class="sub" id="tRate">0.0 msg/s</div>
    </div>
    <div class="card tile">
      <h2>Positive share</h2>
      <div class="v num" id="tShare">—</div>
      <div class="split" aria-hidden="true"><i class="p" id="barP" style="width:50%"></i><i class="n" id="barN" style="width:50%"></i></div>
      <div class="sub" id="tSplit">0 positive · 0 negative</div>
    </div>
    <div class="card tile">
      <h2>Keywords</h2>
      <div class="v num" id="tKw">0</div>
      <div class="sub" id="tKwList">none yet</div>
    </div>
    <div class="card tile">
      <h2>Last message</h2>
      <div class="v num" id="tIdle">—</div>
      <div class="sub" id="tUptime">up 0s</div>
    </div>
  </section>

  <section class="card filterbar">
    <span class="flabel">Keyword</span>
    <div class="chips" id="filters" role="group" aria-label="Filter by keyword"></div>
    <span class="spacer"></span>
    <span class="fnote" id="filterNote">showing all keywords</span>
  </section>

  <section class="cols">
    <div class="card">
      <div class="card-head">
        <h2>Incoming feed</h2>
        <span class="spacer"></span>
        <span class="legend">
          <span><i class="sw p"></i>Positive</span>
          <span><i class="sw n"></i>Negative</span>
        </span>
      </div>
      <ul id="feed"></ul>
      <div class="empty" id="feedEmpty">Waiting for messages on the topic…</div>
    </div>

    <div style="display:grid; gap:1rem;">
      <div class="card">
        <div class="card-head">
          <h2>Sentiment per <span id="winLabel">60s</span> window</h2>
          <span class="spacer"></span>
          <span class="legend" id="chartLegend">
            <span><i class="sw p"></i>Positive</span>
            <span><i class="sw n"></i>Negative</span>
          </span>
          <button class="btn" id="tblBtn" aria-pressed="false">Table</button>
        </div>
        <div class="chartwrap">
          <svg id="bars" viewBox="0 0 640 240" role="img"
               aria-label="Stacked bars of positive and negative message counts per tumbling window"></svg>
        </div>
        <div id="barsTable" hidden></div>
        <div class="empty" id="barsEmpty">No completed windows yet.</div>
      </div>

      <div class="card">
        <div class="card-head">
          <h2>Throughput</h2>
          <span class="spacer"></span>
          <span class="src num" id="rateNow">0 msg/s</span>
        </div>
        <div class="chartwrap">
          <svg id="spark" viewBox="0 0 640 90" role="img"
               aria-label="Messages per second over the last 90 seconds"></svg>
        </div>
      </div>

      <div class="card">
        <h2>By keyword</h2>
        <table>
          <thead><tr><th>Keyword</th><th class="r">Total</th><th class="r">Positive</th><th class="r">Share</th></tr></thead>
          <tbody id="kwBody"><tr><td colspan="4" style="color:var(--text-muted)">nothing yet</td></tr></tbody>
        </table>
      </div>
    </div>
  </section>
</main>

<div class="tip" id="tip" role="status"></div>

<script>
"use strict";
const $ = (id) => document.getElementById(id);
const pct = (a, b) => b ? (100 * a / b) : 0;
const fmtTime = (ms) => new Date(ms).toLocaleTimeString([], {hour:"2-digit", minute:"2-digit", second:"2-digit"});
const esc = (s) => s.replace(/[&<>"']/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));

let latest = null, showTable = false;
let filterKw = null;          // null = all keywords
const allFeed = [];           // every tweet seen, so the filter can re-render

/* Sum a window's per-keyword buckets, honouring the active filter. */
function winAgg(w) {
  if (filterKw) return w.by[filterKw] || {total: 0, pos: 0};
  let total = 0, pos = 0;
  for (const k in w.by) { total += w.by[k].total; pos += w.by[k].pos; }
  return {total, pos};
}
function rateAt(r) {
  if (filterKw) return r.by[filterKw] || 0;
  let n = 0; for (const k in r.by) n += r.by[k];
  return n;
}

/* ---------- feed ---------- */
function matchesFilter(t) { return !filterKw || t.keyword === filterKw; }

function renderFeed() {
  const ul = $("feed");
  ul.innerHTML = "";
  const shown = allFeed.filter(matchesFilter).slice(-60);
  shown.forEach(t => appendTweetEl(t, false));
  $("feedEmpty").hidden = shown.length > 0;
  $("feedEmpty").textContent = allFeed.length && !shown.length
    ? 'No messages for "' + filterKw + '" yet.'
    : "Waiting for messages on the topic…";
}

function addTweet(t) {
  allFeed.push(t);
  if (allFeed.length > 400) allFeed.shift();
  if (!matchesFilter(t)) return;
  appendTweetEl(t, true);
  $("feedEmpty").hidden = true;
}

function appendTweetEl(t, prepend) {
  const ul = $("feed");
  const li = document.createElement("li");
  const cls = t.positive ? "p" : "n";
  li.innerHTML =
    '<i class="rail ' + cls + '"></i>' +
    '<div class="body">' +
      '<div class="meta">' +
        '<span class="tag ' + cls + '">' + (t.positive ? "POS" : "NEG") + '</span>' +
        '<span class="kw mono">' + esc(t.keyword) + '</span>' +
        '<span class="mono num">' + fmtTime(t.ts) + '</span>' +
      '</div>' +
      '<div class="txt">' + esc(t.text) + '</div>' +
    '</div>';
  if (prepend) ul.prepend(li); else ul.insertBefore(li, ul.firstChild);
  while (ul.children.length > 60) ul.lastChild.remove();
}

/* ---------- keyword filter ---------- */
function renderFilters(keywords) {
  const box = $("filters");
  const wanted = ["__ALL__"].concat(keywords.map(k => k.keyword));
  // Rebuild only when the keyword set changes, so clicking is not interrupted.
  if (box.dataset.sig === wanted.join("|")) {
    box.querySelectorAll(".chip").forEach(c =>
      c.setAttribute("aria-pressed", String((c.dataset.kw || null) === filterKw)));
    return;
  }
  box.dataset.sig = wanted.join("|");
  box.innerHTML = "";

  const mk = (label, kw, count) => {
    const b = document.createElement("button");
    b.className = "chip";
    b.type = "button";
    b.setAttribute("aria-pressed", String(kw === filterKw));
    if (kw) b.dataset.kw = kw;
    b.innerHTML = esc(label) + (count === undefined ? "" : '<span class="n">' + count + "</span>");
    b.addEventListener("click", () => {
      filterKw = kw;
      renderFeed();
      if (latest) render(latest);
    });
    box.appendChild(b);
  };

  mk("All", null);
  keywords.forEach(k => mk(k.keyword, k.keyword, k.total));
  if (!keywords.length) {
    const s = document.createElement("span");
    s.className = "fnote";
    s.textContent = "no keywords seen yet";
    box.appendChild(s);
  }
}

/* ---------- stacked bars: volume + polarity in one chart ---------- */
function drawBars(w) {
  const svg = $("bars"), W = 640, H = 240, padL = 34, padR = 8, padT = 16, padB = 26;
  $("barsEmpty").hidden = w.length > 0;
  if (!w.length) { svg.innerHTML = ""; return; }

  w = w.map(d => Object.assign({start: d.start}, winAgg(d)));   // apply keyword filter
  const max = Math.max(...w.map(d => d.total), 1);
  const plotW = W - padL - padR, plotH = H - padT - padB;
  const step = plotW / w.length, bw = Math.min(46, step * 0.68);
  const y = (v) => padT + plotH - (v / max) * plotH;
  let s = "";

  // recessive gridlines + y labels
  const ticks = 4;
  s += '<g class="grid">';
  for (let i = 0; i <= ticks; i++) {
    const v = max * i / ticks, yy = y(v);
    s += '<line x1="' + padL + '" y1="' + yy.toFixed(1) + '" x2="' + (W - padR) + '" y2="' + yy.toFixed(1) + '"/>';
    s += '<text class="axis" x="' + (padL - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + Math.round(v) + '</text>';
  }
  s += '</g>';

  w.forEach((d, i) => {
    const cx = padL + step * i + step / 2, x = cx - bw / 2;
    const neg = d.total - d.pos;
    const hNeg = (neg / max) * plotH, hPos = (d.pos / max) * plotH;
    const base = padT + plotH;
    const GAP = 2;   // surface gap between stacked segments

    // negative sits on the baseline; positive stacks above it with a 2px gap
    if (neg > 0) s += '<rect x="' + x.toFixed(1) + '" y="' + (base - hNeg).toFixed(1) +
                      '" width="' + bw.toFixed(1) + '" height="' + Math.max(0, hNeg).toFixed(1) +
                      '" fill="var(--neg)"/>';
    if (d.pos > 0) {
      const yTop = base - hNeg - GAP - hPos;
      s += '<rect x="' + x.toFixed(1) + '" y="' + yTop.toFixed(1) +
           '" width="' + bw.toFixed(1) + '" height="' + Math.max(0, hPos).toFixed(1) +
           '" rx="4" fill="var(--pos)"/>';   // 4px rounded data-end
    }
    // direct-label the most recent window only (never every bar)
    if (i === w.length - 1 && d.total) {
      const yTop = base - hNeg - GAP - hPos;
      const above = yTop - 6;
      if (above >= padT + 8) {
        s += '<text class="dlabel" x="' + cx.toFixed(1) + '" y="' + above.toFixed(1) +
             '" text-anchor="middle">' + pct(d.pos, d.total).toFixed(0) + '%</text>';
      } else {
        // No headroom: sit the label inside the bar, in the surface color so it
        // stays legible on the fill instead of dark-on-blue.
        s += '<text class="dlabel" fill="var(--surface-2)" x="' + cx.toFixed(1) +
             '" y="' + (yTop + 14).toFixed(1) + '" text-anchor="middle">' +
             pct(d.pos, d.total).toFixed(0) + '%</text>';
      }
    }
    s += '<text class="axis" x="' + cx.toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle">' +
         new Date(d.start).toLocaleTimeString([], {hour:"2-digit", minute:"2-digit"}) + '</text>';
    // hover target is wider than the mark
    s += '<rect class="bar-hit" x="' + (cx - step / 2).toFixed(1) + '" y="' + padT +
         '" width="' + step.toFixed(1) + '" height="' + plotH + '" tabindex="0"' +
         ' data-i="' + i + '"><title>' + fmtTime(d.start) + ' — ' + d.total + ' total, ' +
         d.pos + ' positive (' + pct(d.pos, d.total).toFixed(1) + '%)</title></rect>';
    s += '<rect class="bar-hi" x="' + x.toFixed(1) + '" y="' + padT + '" width="' + bw.toFixed(1) +
         '" height="' + plotH + '" opacity="0"/>';
  });
  svg.innerHTML = s;

  svg.querySelectorAll(".bar-hit").forEach(el => {
    const d = w[+el.dataset.i];
    const show = (ev) => {
      const t = $("tip");
      t.innerHTML = '<b>' + fmtTime(d.start) + '</b><br>' + d.total + ' messages<br>' +
                    d.pos + ' positive · ' + (d.total - d.pos) + ' negative<br>' +
                    pct(d.pos, d.total).toFixed(1) + '% positive';
      t.style.opacity = 1;
      const r = el.getBoundingClientRect();
      t.style.left = Math.min(window.innerWidth - 170, r.left + r.width / 2 - 70) + "px";
      t.style.top = (r.top - t.offsetHeight - 8) + "px";
    };
    el.addEventListener("mouseenter", show);
    el.addEventListener("focus", show);
    const hide = () => { $("tip").style.opacity = 0; };
    el.addEventListener("mouseleave", hide);
    el.addEventListener("blur", hide);
  });
}

function drawBarsTable(w) {
  w = w.map(d => Object.assign({start: d.start}, winAgg(d)));
  if (!w.length) { $("barsTable").innerHTML = ""; return; }
  let h = '<table><thead><tr><th>Window</th><th class="r">Total</th><th class="r">Positive</th><th class="r">Negative</th><th class="r">Share</th></tr></thead><tbody>';
  [...w].reverse().forEach(d => {
    h += '<tr><td class="mono">' + fmtTime(d.start) + '</td><td class="r num">' + d.total +
         '</td><td class="r num">' + d.pos + '</td><td class="r num">' + (d.total - d.pos) +
         '</td><td class="r num">' + pct(d.pos, d.total).toFixed(1) + '%</td></tr>';
  });
  $("barsTable").innerHTML = h + "</tbody></table>";
}

/* ---------- throughput sparkline ---------- */
function drawSpark(rateRaw) {
  const svg = $("spark"), W = 640, H = 90, padT = 10, padB = 16;
  const rate = rateRaw.map(r => ({t: r.t, n: rateAt(r)}));      // apply keyword filter
  const max = Math.max(...rate.map(d => d.n), 1);
  const plotH = H - padT - padB, step = W / Math.max(1, rate.length - 1);
  const y = (v) => padT + plotH - (v / max) * plotH;
  const pts = rate.map((d, i) => [i * step, y(d.n)]);
  const line = pts.map((p, i) => (i ? "L" : "M") + p[0].toFixed(1) + " " + p[1].toFixed(1)).join(" ");
  const area = line + " L " + W + " " + (padT + plotH) + " L 0 " + (padT + plotH) + " Z";
  const last = pts[pts.length - 1];
  svg.innerHTML =
    '<path d="' + area + '" fill="var(--pos)" opacity="0.12"/>' +
    '<line class="gridline" x1="0" y1="' + (padT + plotH) + '" x2="' + W + '" y2="' + (padT + plotH) +
      '" stroke="var(--rule)" stroke-width="1"/>' +
    '<path d="' + line + '" fill="none" stroke="var(--pos)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>' +
    (last ? '<circle cx="' + last[0].toFixed(1) + '" cy="' + last[1].toFixed(1) +
            '" r="4" fill="var(--pos)" stroke="var(--surface-2)" stroke-width="2"/>' : "") +
    '<text class="axis" x="2" y="' + (H - 4) + '">' + rate.length + 's ago</text>' +
    '<text class="axis" x="' + (W - 2) + '" y="' + (H - 4) + '" text-anchor="end">now</text>' +
    '<text class="axis" x="2" y="' + (padT + 4) + '">' + max + '/s</text>';
}

/* ---------- tiles + keyword table ---------- */
function render(st) {
  latest = st;
  renderFilters(st.keywords);

  // Headline numbers follow the filter: one keyword's slice, or everything.
  let total = st.total, positive = st.positive;
  if (filterKw) {
    const k = st.keywords.find(x => x.keyword === filterKw);
    total = k ? k.total : 0;
    positive = k ? k.pos : 0;
  }
  const negative = total - positive;

  $("tTotal").textContent = total.toLocaleString();
  const share = pct(positive, total);
  $("tShare").textContent = total ? share.toFixed(1) + "%" : "—";
  $("barP").style.width = (total ? share : 50) + "%";
  $("barN").style.width = (total ? 100 - share : 50) + "%";
  $("tSplit").textContent = positive.toLocaleString() + " positive · " +
                            negative.toLocaleString() + " negative";
  $("filterNote").textContent = filterKw
    ? 'filtered to "' + filterKw + '" — ' + total.toLocaleString() + " messages"
    : "showing all keywords";

  const recent = st.rate.slice(-10);
  const rps = recent.reduce((a, d) => a + rateAt(d), 0) / Math.max(1, recent.length);
  $("tRate").textContent = rps.toFixed(1) + " msg/s";
  $("rateNow").textContent = (st.rate.length ? rateAt(st.rate[st.rate.length - 1]) : 0) + " msg/s";

  $("tKw").textContent = st.keywords.length;
  $("tKwList").textContent = st.keywords.length
    ? st.keywords.slice(0, 4).map(k => k.keyword).join(", ") : "none yet";
  $("tIdle").textContent = st.idle === null ? "—" : st.idle + "s";
  $("tUptime").textContent = "up " + st.uptime + "s" +
    (st.malformed ? " · " + st.malformed + " malformed" : "");

  $("winLabel").textContent = (st.windowMs / 1000) + "s";
  $("src").textContent = st.source;
  const live = st.connected && (st.idle === null || st.idle < 15);
  $("dot").className = "dot " + (st.connected ? (live ? "live" : "") : "down");
  $("statusText").textContent = !st.connected ? "broker unreachable"
                              : (live ? "receiving" : "connected · idle");
  $("demoBanner").hidden = !/^demo/.test(st.source);

  $("kwBody").innerHTML = st.keywords.length
    ? st.keywords.map(k =>
        '<tr' + (filterKw === k.keyword ? ' style="font-weight:600"' : '') +
        '><td class="mono">' + esc(k.keyword) + '</td><td class="r num">' + k.total +
        '</td><td class="r num">' + k.pos + '</td><td class="r num">' +
        pct(k.pos, k.total).toFixed(1) + '%</td></tr>').join("")
    : '<tr><td colspan="4" style="color:var(--text-muted)">nothing yet</td></tr>';

  if (showTable) drawBarsTable(st.windows); else drawBars(st.windows);
  drawSpark(st.rate);
}

$("tblBtn").addEventListener("click", () => {
  showTable = !showTable;
  $("tblBtn").setAttribute("aria-pressed", String(showTable));
  $("bars").hidden = showTable;
  $("barsTable").hidden = !showTable;
  $("chartLegend").style.visibility = showTable ? "hidden" : "";
  if (latest) { if (showTable) drawBarsTable(latest.windows); else drawBars(latest.windows); }
});

/* ---------- SSE ---------- */
function connect() {
  const es = new EventSource("/events");
  es.onmessage = (ev) => {
    const m = JSON.parse(ev.data);
    if (m.type === "hello") {
      allFeed.length = 0;
      (m.feed || []).forEach(t => allFeed.push(t));
      render(m.stats);
      renderFeed();
    }
    else if (m.type === "tweet") addTweet(m.tweet);
    else if (m.type === "stats") render(m.stats);
  };
  es.onerror = () => {
    $("dot").className = "dot down";
    $("statusText").textContent = "reconnecting…";
    // EventSource retries on its own; nothing to do here.
  };
}
connect();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(
        description="Live web dashboard for the classified-tweets stream.")
    ap.add_argument("--port", type=int, default=7070)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--broker", default=DEFAULT_BROKER)
    ap.add_argument("--topic", default=DEFAULT_TOPIC)
    ap.add_argument("--window", type=int, default=DEFAULT_WINDOW_MS,
                    help="tumbling window in ms (default 60000, matches Contract 6)")
    ap.add_argument("--from-beginning", action="store_true",
                    help="replay messages already on the topic instead of only new ones")
    ap.add_argument("--demo", action="store_true",
                    help="generate a synthetic feed; does not touch Kafka")
    ap.add_argument("--demo-rate", type=int, default=12)
    ap.add_argument("--keywords", default="work,school",
                    help="demo-mode keywords (comma separated)")
    args = ap.parse_args()

    global STATE
    STATE = State(args.window)

    if args.demo:
        kws = [k.strip().lower() for k in args.keywords.split(",") if k.strip()]
        t = threading.Thread(target=demo_loop, args=(args.demo_rate, kws), daemon=True)
    else:
        try:
            import confluent_kafka  # noqa: F401
        except ImportError:
            sys.exit("confluent_kafka is not installed. Run setup_vm.sh, or use --demo.")
        t = threading.Thread(target=kafka_loop,
                             args=(args.broker, args.topic, args.from_beginning),
                             daemon=True)
    t.start()
    threading.Thread(target=stats_loop, daemon=True).start()

    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    srv.daemon_threads = True

    def stop(*_):
        RUNNING.clear()
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print("\n  Dashboard  ->  http://%s:%d\n" % (args.host, args.port))
    print("  source: %s" % ("DEMO (synthetic)" if args.demo
                            else "%s / %s" % (args.broker, args.topic)))
    print("  Ctrl-C to stop.\n")
    try:
        srv.serve_forever()
    finally:
        RUNNING.clear()
        print("stopped.")


if __name__ == "__main__":
    main()
