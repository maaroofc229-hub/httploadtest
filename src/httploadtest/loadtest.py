"""Load tests of Unbxd services with k6: request files, the k6 run (in a cluster or locally), its summary,
peak RPS from Datadog and replica sizing. Behind `unbxd loadtest` (cli/loadtest.py).

Imported from ~/holiday-test-unbxd (the BFCM 2025 scripts): extract_*_requests.py, replay_request.py,
k6run.sh / run-stress-test.sh and their .js, parse_k6_summary.py, calculate_resources*.py,
get_peak_rps_datadog.py, check_gitops_replicas.py.

Request file: JSONL, one request per line, the format the old k6 scripts read:
  {"type": "get",  "path": "/v1.0/sites/<site>/tag", "query_string": "q=shoes", "name": "/v1.0/sites/{site}/tag"}
  {"type": "post", "path": "/v1.0/sites/<site>/rerank", "payload": {...}, "sitekey": "<site>"}
`name` groups URLs in k6's metrics (the path with the site key replaced); `headers` is optional.

In a cluster, k6 runs in a pod (K6_IMAGE) next to the service. The pod waits for /work/go, so the script
and request file are copied in first (a tar over the mgmt host's ssh stdin); it runs k6 once, keeps the
results until the deadline, and is deleted when they are fetched. A test is a list of steps at a constant
rate (one step for `run`, several for `stress`), each a k6 scenario with its own metrics in the summary.
"""
from __future__ import annotations

import base64
import io
import json
import math
import random
import re
import shlex
import subprocess
import tarfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from urllib.parse import urlsplit

K6_IMAGE = "grafana/k6:1.3.0"
POD_PREFIX = "unbxd-k6-"
WORK = "/work"
BEGIN, END, SPLIT = "__UNBXD_K6_BEGIN__", "__UNBXD_K6_END__", "__UNBXD_K6_SPLIT__"
EXISTS, STARTED = "__UNBXD_K6_EXISTS__", "__UNBXD_K6_STARTED__"
POD_GRACE_SECONDS = 1800  # the pod outlives the test by this much (time to fetch), then Kubernetes stops it
HEALTH_PATHS = ("/monitor", "/health", "/healthz", "/ready", "/readyz", "/metrics", "/favicon.ico")

# Datadog's `region` tag per unbxd region (GCP: the cloud region; AWS: the AWS region).
DD_REGION = {
    "gcpeu": "europe-west1", "gcpapac": "asia-south1", "gcpanz": "australia-southeast1", "pilot": "us-east4",
    "us": "us-east-1", "eu": "eu-west-2", "apac": "ap-southeast-1", "anz": "ap-southeast-2",
}

# RPS of a service as Datadog sees it; {region} is filled with DD_REGION. Several queries are summed.
PEAK_QUERIES = {
    "ner": ["sum:ner.requests.count{region:{region}}.as_rate()"],
    "qcs": ["sum:mimir.node.network.duration.count{region:{region},downstream:qcs}.as_rate()"],
    "reranker": [
        "sum:mimir.node.network.duration.count{region:{region},downstream:reranker.rerank}.as_rate()",
        "sum:mimir.node.network.duration.count{region:{region},downstream:reranker.recommend}.as_rate()",
        "sum:mimir.node.network.duration.count{region:{region},downstream:semantic_search}.as_rate()",
        "sum:mimir.node.network.duration.count{region:{region},downstream:facet_aff_reranker}.as_rate()",
    ],
    "recommender": [
        "sum:recommender.v2.algo.time.vavv2.count{region:{region}}.as_rate()",
        "sum:recommender.v2.algo.time.babv2.count{region:{region}}.as_rate()",
        "sum:recommender.v2.algo.time.rfuv2.count{region:{region}}.as_rate()",
    ],
}

# Reranker logs name the API, not the path.
RERANKER_PATHS = {
    "rerank": "/v1.0/sites/{site}/rerank",
    "recommend_v2": "/v2.0/sites/{site}/recommend",
    "recommend": "/v1.0/sites/{site}/recommend",
}


# ---------------------------------------------------------------- request files

_ACCESS = re.compile(r'"(GET|POST|PUT|DELETE) (/\S*) HTTP/[\d.]+"\s+(\d{3})')
_OUTBOUND = re.compile(r'https?://\S+ "$')
_GO_RECEIVED = re.compile(r"received request.*?(\{.*\})\s*$", re.IGNORECASE)
_PY_RECEIVED = re.compile(r"Recieved\s+(.*?)\s+with headers:\s*(.*?)\s+for sitekey:\s*(\S+)", re.IGNORECASE)


def name_for(path: str, site: str | None = None) -> str:
    """The path with the site key replaced, so k6 groups metrics per endpoint instead of per URL."""
    site = site or site_in(path)
    return path.replace(f"/{site}/", "/{site}/").replace(f"/{site}", "/{site}") if site else path


def site_in(path: str) -> str | None:
    parts = path.split("/")
    if "sites" in parts and parts.index("sites") + 1 < len(parts):
        return parts[parts.index("sites") + 1] or None
    return None


def parse_line(line: str, include_errors: bool = False) -> dict | None:
    """One request from a log line, or None. Understands access-log lines (NER's Apache style, QCS's uvicorn:
    `"GET /path?q HTTP/1.1" 200`; GETs only, a POST line has no body), the Go reranker's `received request {json}`
    and the Python reranker's `Recieved <payload> with headers: {...} for sitekey: <site>`."""
    m = _ACCESS.search(line)
    if m and _OUTBOUND.search(line[:m.start() + 1]):
        return None  # urllib3's log of a call the service made (to configstore …), not one it received
    if m:
        method, target, status = m.group(1), m.group(2), int(m.group(3))
        parts = urlsplit(target)
        if method != "GET" or parts.path in HEALTH_PATHS or parts.path.startswith("/health"):
            return None
        if status >= 400 and not include_errors:
            return None
        return {"type": "get", "path": parts.path, "query_string": parts.query, "sitekey": site_in(parts.path),
                "name": name_for(parts.path)}
    m = _GO_RECEIVED.search(line)
    if m:
        try:
            data = json.loads(m.group(1))
        except json.JSONDecodeError:
            return None
        site, api, payload = data.get("sitekey"), data.get("api"), data.get("payload")
        if not site or payload is None:
            return None
        path = RERANKER_PATHS.get(api or "", RERANKER_PATHS["recommend_v2"]).format(site=site)
        return {"type": "post", "path": path, "payload": payload, "sitekey": site, "name": name_for(path, site)}
    m = _PY_RECEIVED.search(line)
    if m:
        import ast

        raw, site = m.group(1).strip(), m.group(3).strip()
        if raw.startswith("{"):
            try:
                payload = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return None
            api = "rerank" if isinstance(payload, dict) and payload.get("rankingContext") is not None else "recommend_v2"
            path = RERANKER_PATHS[api].format(site=site)
            return {"type": "post", "path": path, "payload": payload, "sitekey": site, "name": name_for(path, site)}
        path = RERANKER_PATHS["recommend"].format(site=site)
        return {"type": "get", "path": path, "query_string": raw.lstrip("?"), "sitekey": site, "name": name_for(path, site)}
    return None


def extract(lines: Iterable[str], include_errors: bool = False) -> Iterator[dict]:
    for line in lines:
        entry = parse_line(line, include_errors)
        if entry:
            yield entry


def logs_command(prefix: str, namespace: str, since: str, limit: int) -> str:
    """Request-looking lines from every pod whose name starts with `prefix` (all containers), between the markers.
    Filtered on the mgmt host so only those lines cross the IAP tunnel."""
    ns = shlex.quote(namespace)
    pods = f"kubectl get pods -n {ns} --no-headers -o custom-columns=:metadata.name | grep -E {shlex.quote('^' + re.escape(prefix))}"
    return (
        f"echo {BEGIN}; for p in $({pods}); do kubectl logs -n {ns} \"$p\" --all-containers --since={shlex.quote(since)} 2>/dev/null; done"
        f" | grep -E 'HTTP/1|HTTP/2|[Rr]eceived request|[Rr]ecieved ' | head -n {int(limit)}; echo {END}"
    )


def read_requests(path: Path) -> list[dict]:
    """A request file, checked: every line is JSON with a `path`."""
    out = []
    for n, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path}:{n}: not JSON ({exc.msg})") from exc
        if not isinstance(entry, dict) or not str(entry.get("path", "")).startswith("/"):
            raise ValueError(f"{path}:{n}: needs a \"path\" starting with / (see `unbxd loadtest requests`)")
        out.append(entry)
    if not out:
        raise ValueError(f"{path} has no requests")
    return out


def sample(entries: list[dict], limit: int, seed: int = 0) -> list[dict]:
    return entries if len(entries) <= limit else random.Random(seed).sample(entries, limit)


def request_parts(entry: dict, base: str) -> tuple[str, str, str | None]:
    """(METHOD, url, body) of one request against `base`."""
    method = str(entry.get("method") or entry.get("type") or "get").upper()
    url = base.rstrip("/") + entry["path"]
    query = str(entry.get("query_string") or "").lstrip("?")
    if query:
        url += "?" + query
    payload = entry.get("payload")
    body = None if payload is None else payload if isinstance(payload, str) else json.dumps(payload)
    return method, url, body


def curl_command(entry: dict, base: str) -> str:
    method, url, body = request_parts(entry, base)
    parts = ["curl", "-sS", "-X", method]
    for key, value in (entry.get("headers") or {}).items():
        parts += ["-H", f"{key}: {value}"]
    if body is not None:
        parts += ["-H", "Content-Type: application/json", "-d", body]
    return " ".join(shlex.quote(p) for p in parts + [url])


# ---------------------------------------------------------------- the test plan

def seconds(text: str) -> int:
    """'90', '90s', '5m', '1h', '1m30s' -> seconds."""
    text = text.strip().lower()
    if text.isdigit():
        return int(text)
    parts = re.findall(r"(\d+)\s*([hms])", text)
    if not parts or "".join(n + u for n, u in parts) != re.sub(r"\s+", "", text):
        raise ValueError(f"not a duration: {text!r} (e.g. 90s, 5m, 1h)")
    return sum(int(n) * {"h": 3600, "m": 60, "s": 1}[u] for n, u in parts)


def constant_steps(rps: int, duration_s: int) -> list[dict]:
    return [{"rps": rps, "seconds": duration_s}]


def stress_steps(start: int, end: int, count: int, step_s: int) -> list[dict]:
    """`count` steps from `start` to `end` RPS (evenly spaced, rounded), each `step_s` long."""
    if count < 2:
        return [{"rps": end, "seconds": step_s}]
    rates = [round(start + (end - start) * i / (count - 1)) for i in range(count)]
    return [{"rps": max(1, r), "seconds": step_s} for r in rates]


def total_seconds(steps: list[dict]) -> int:
    return sum(s["seconds"] for s in steps)


def total_requests(steps: list[dict]) -> int:
    return sum(s["rps"] * s["seconds"] for s in steps)


K6_SCRIPT = r"""// unbxd loadtest: constant-rate steps over a request file (unbxdtools/loadtest.py writes this).
import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';

const TARGET = (__ENV.TARGET || '').replace(/\/+$/, '');
const STEPS = JSON.parse(__ENV.STEPS || '[{"rps":1,"seconds":10}]');
const SUMMARY = __ENV.SUMMARY || 'summary.json';
const requests = new SharedArray('requests', () =>
  open(__ENV.REQUESTS || 'requests.jsonl').split('\n').filter((l) => l.trim()).map((l) => JSON.parse(l)));
const byClass = {
  '2': new Counter('status_2xx'), '3': new Counter('status_3xx'), '4': new Counter('status_4xx'),
  '5': new Counter('status_5xx'), '0': new Counter('status_none'),
};

const scenarios = {};
const thresholds = {};
let start = 0;
STEPS.forEach((step, i) => {
  const name = `step${i + 1}`;
  scenarios[name] = {
    executor: 'constant-arrival-rate', rate: step.rps, timeUnit: '1s', duration: `${step.seconds}s`,
    startTime: `${start}s`, preAllocatedVUs: Math.max(10, Math.ceil(step.rps / 4)), maxVUs: Math.max(50, step.rps),
    gracefulStop: '5s',
  };
  start += step.seconds;
  // Thresholds that always pass, so the summary carries each step's own numbers.
  thresholds[`http_req_duration{scenario:${name}}`] = ['max>=0'];
  thresholds[`http_req_failed{scenario:${name}}`] = ['rate>=0'];
  thresholds[`http_reqs{scenario:${name}}`] = ['count>=0'];
  thresholds[`dropped_iterations{scenario:${name}}`] = ['count>=0'];
});

export const options = {
  scenarios, thresholds, discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
};

export default function () {
  const r = requests[Math.floor(Math.random() * requests.length)];
  const method = String(r.method || r.type || 'get').toUpperCase();
  let url = TARGET + r.path;
  const query = String(r.query_string || '').replace(/^\?/, '');
  if (query) url += '?' + query;
  const body = r.payload === undefined || r.payload === null ? null
    : (typeof r.payload === 'string' ? r.payload : JSON.stringify(r.payload));
  const headers = Object.assign(body === null ? {} : { 'Content-Type': 'application/json' }, r.headers || {});
  const res = http.request(method, url, body, { headers, tags: { name: r.name || r.path } });
  (byClass[String(Math.floor(res.status / 100))] || byClass['0']).add(1);
}

export function handleSummary(data) {
  data.unbxd = { target: TARGET, steps: STEPS };
  return { [SUMMARY]: JSON.stringify(data) };
}
"""


def k6_env(target: str, steps: list[dict], requests_path: str, summary_path: str) -> dict[str, str]:
    return {"TARGET": target, "STEPS": json.dumps(steps), "REQUESTS": requests_path, "SUMMARY": summary_path}


# ---------------------------------------------------------------- the k6 pod

def pod_name(service: str) -> str:
    slug = re.sub(r"[^a-z0-9-]+", "-", service.lower()).strip("-")
    return (POD_PREFIX + slug)[:63].rstrip("-")


def pod_manifest(service: str, namespace: str, env: dict[str, str], deadline_s: int, image: str = K6_IMAGE) -> dict:
    run = (f"while [ ! -f {WORK}/go ]; do sleep 1; done; cd {WORK}; k6 run --no-color script.js > k6.log 2>&1; "
           f"echo $? > exit; sleep {deadline_s}")
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name(service), "namespace": namespace,
                     "labels": {"app": "unbxd-k6", "unbxd/service": re.sub(r"[^A-Za-z0-9_.-]", "-", service)[:63]}},
        "spec": {
            "restartPolicy": "Never",
            "activeDeadlineSeconds": deadline_s,
            "terminationGracePeriodSeconds": 5,
            "containers": [{
                "name": "k6",
                "image": image,
                "command": ["sh", "-c", run],
                "workingDir": WORK,
                "env": [{"name": k, "value": v} for k, v in env.items()],
                "resources": {"requests": {"cpu": "500m", "memory": "512Mi"}, "limits": {"cpu": "2", "memory": "2Gi"}},
                "volumeMounts": [{"name": "work", "mountPath": WORK}],
            }],
            "volumes": [{"name": "work", "emptyDir": {}}],
        },
    }


def bundle(requests: list[dict]) -> str:
    """base64 of a tar.gz with script.js, requests.jsonl and, last, `go` (the pod starts k6 when it appears)."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in (("script.js", K6_SCRIPT.encode()),
                           ("requests.jsonl", "".join(json.dumps(r) + "\n" for r in requests).encode()),
                           ("go", b"")):
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(data), 0o644, int(time.time())
            tar.addfile(info, io.BytesIO(data))
    return base64.b64encode(buf.getvalue()).decode()


def start_command(manifest: dict) -> str:
    """Create the pod (refuse if one is there), wait until it runs, then unpack the bundle from stdin into it."""
    name, ns = shlex.quote(manifest["metadata"]["name"]), shlex.quote(manifest["metadata"]["namespace"])
    body = shlex.quote(json.dumps(manifest))
    return (
        f"t=$(mktemp) && base64 -d > \"$t\" && "
        f"if kubectl get pod {name} -n {ns} >/dev/null 2>&1; then echo {EXISTS}; rm -f \"$t\"; exit 3; fi && "
        f"printf '%s' {body} | kubectl apply -f - && "
        f"kubectl wait --for=condition=Ready pod/{name} -n {ns} --timeout=300s && "
        f"kubectl exec -i -n {ns} {name} -- tar xzf - -C {WORK} < \"$t\" && rm -f \"$t\" && echo {STARTED}"
    )


def poll_command(service: str, namespace: str) -> str:
    """Pod phase, then (between the markers) k6's exit code or `running`, then the log's last lines."""
    name, ns = shlex.quote(pod_name(service)), shlex.quote(namespace)
    inner = f"echo {BEGIN}; cat {WORK}/exit 2>/dev/null || echo running; tail -n 3 {WORK}/k6.log 2>/dev/null; echo {END}"
    return (f"echo phase=$(kubectl get pod {name} -n {ns} -o jsonpath='{{.status.phase}}' 2>/dev/null || echo none); "
            f"kubectl exec -n {ns} {name} -- sh -c {shlex.quote(inner)} 2>/dev/null || true")


def fetch_command(service: str, namespace: str, log_lines: int = 60) -> str:
    name, ns = shlex.quote(pod_name(service)), shlex.quote(namespace)
    inner = (f"echo {BEGIN}; cat {WORK}/summary.json 2>/dev/null; echo; echo {SPLIT}; "
             f"tail -n {int(log_lines)} {WORK}/k6.log 2>/dev/null; echo {END}")
    return f"kubectl exec -n {ns} {name} -- sh -c {shlex.quote(inner)}"


def delete_command(service: str, namespace: str) -> str:
    return f"kubectl delete pod {shlex.quote(pod_name(service))} -n {shlex.quote(namespace)} --ignore-not-found --wait=false"


def has_line(output: str, marker: str) -> bool:
    """`marker` printed on a line of its own. The mgmt-host wrapper echoes the command first (`CMD[1]: …`), and
    that echo contains every marker the command prints, so a plain substring test would match it."""
    return any(line.strip() == marker for line in output.splitlines())


def between(output: str) -> str | None:
    """What the remote command printed between its BEGIN and END lines (the echoed command is ignored)."""
    lines = output.splitlines()
    end = next((i for i in range(len(lines) - 1, -1, -1) if lines[i].strip() == END), None)
    if end is None:
        return None
    start = next((i for i in range(end - 1, -1, -1) if lines[i].strip() == BEGIN), None)
    return None if start is None else "\n".join(lines[start + 1:end])


def parse_poll(output: str) -> dict:
    """{phase, exit (int or None while running), log: [last lines]} from poll_command's output."""
    found = re.findall(r"^phase=(\S*)\s*$", output, re.MULTILINE)
    phase = (found[-1] if found else "") or "none"
    inner = between(output)
    if inner is None:
        return {"phase": phase, "exit": None, "log": [], "reachable": False}
    lines = inner.splitlines()
    head = lines[0].strip() if lines else "running"
    return {"phase": phase, "exit": int(head) if head.lstrip("-").isdigit() else None, "log": lines[1:], "reachable": True}


def parse_fetch(output: str) -> tuple[dict | None, str]:
    """(summary or None, log tail) from fetch_command's output."""
    inner = between(output)
    if inner is None:
        return None, output[-2000:]
    lines = inner.splitlines()
    cut = next((i for i, line in enumerate(lines) if line.strip() == SPLIT), len(lines))
    summary_text, log = "\n".join(lines[:cut]).strip(), "\n".join(lines[cut + 1:])
    try:
        summary = json.loads(summary_text) if summary_text else None
    except json.JSONDecodeError:
        summary = None
    return summary, log.strip("\n")


def run_local(target: str, steps: list[dict], requests: list[dict], out_dir: Path, k6_bin: str = "k6") -> tuple[int, dict | None]:
    """k6 on this machine (output streams to the terminal); (k6 exit code, summary or None)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "script.js").write_text(K6_SCRIPT)
    (out_dir / "requests.jsonl").write_text("".join(json.dumps(r) + "\n" for r in requests))
    summary_path = out_dir / "summary.json"
    env = k6_env(target, steps, str(out_dir / "requests.jsonl"), str(summary_path))
    import os

    argv = [k6_bin, "run", "--no-color", *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], str(out_dir / "script.js")]
    code = subprocess.call(argv, env={**os.environ, "K6_NO_USAGE_REPORT": "true"})
    summary = json.loads(summary_path.read_text()) if summary_path.exists() else None
    return code, summary


# ---------------------------------------------------------------- the summary

def _values(metrics: dict, name: str) -> dict:
    """A metric's numbers: handleSummary data keeps them under `values`, the old --summary-export didn't."""
    m = metrics.get(name) or {}
    return m.get("values", m)


def _latency(v: dict) -> dict:
    return {"avg": v.get("avg"), "p50": v.get("med"), "p90": v.get("p(90)"), "p95": v.get("p(95)"),
            "p99": v.get("p(99)"), "max": v.get("max")}


def parse_summary(data: dict) -> dict:
    """The numbers that matter from a k6 summary (ours, or an old --summary-export file)."""
    metrics = data.get("metrics", {})
    steps_in = (data.get("unbxd") or {}).get("steps") or []
    reqs, failed = _values(metrics, "http_reqs"), _values(metrics, "http_req_failed")
    count = int(reqs.get("count", 0))
    dropped = int(_values(metrics, "dropped_iterations").get("count", 0))
    secs = total_seconds(steps_in) if steps_in else None
    steps = []
    for i, step in enumerate(steps_in, 1):
        tag = f"{{scenario:step{i}}}"
        n = int(_values(metrics, f"http_reqs{tag}").get("count", 0))
        lost = int(_values(metrics, f"dropped_iterations{tag}").get("count", 0))
        f = _values(metrics, f"http_req_failed{tag}")
        steps.append({
            "step": i, "target_rps": step["rps"], "seconds": step["seconds"], "requests": n,
            "rps": n / step["seconds"] if step["seconds"] else 0.0,
            "error_rate": f.get("rate", f.get("value", 0.0)) or 0.0,
            "dropped": lost, "dropped_rate": lost / (n + lost) if n + lost else 0.0,
            "latency_ms": _latency(_values(metrics, f"http_req_duration{tag}")),
        })
    return {
        "target": (data.get("unbxd") or {}).get("target"),
        "requests": count,
        "rps": count / secs if secs else reqs.get("rate", 0.0),
        "error_rate": failed.get("rate", failed.get("value", 0.0)) or 0.0,
        "dropped": dropped,
        "dropped_rate": dropped / (count + dropped) if count + dropped else 0.0,
        "latency_ms": _latency(_values(metrics, "http_req_duration")),
        "status": {k: int(_values(metrics, f"status_{k}").get("count", 0)) for k in ("2xx", "3xx", "4xx", "5xx", "none")},
        "steps": steps,
    }


def problems(numbers: dict, max_error_rate: float, max_p95: float | None, max_dropped_rate: float = 0.01) -> list[str]:
    """Why a run (or one step) did not hold: errors over the limit, p95 over the limit, k6 unable to keep the rate."""
    out = []
    if not numbers.get("requests"):
        out.append("no requests were sent")
    if numbers["error_rate"] > max_error_rate:
        out.append(f"error rate {numbers['error_rate']:.2%} > {max_error_rate:.2%}")
    p95 = numbers["latency_ms"].get("p95")
    if max_p95 is not None and p95 is not None and p95 > max_p95:
        out.append(f"p95 {p95:.0f} ms > {max_p95:.0f} ms")
    if numbers["dropped_rate"] > max_dropped_rate:
        out.append(f"{numbers['dropped_rate']:.1%} of iterations dropped (the service, or k6's VUs, could not keep the rate)")
    return out


def sustained(summary: dict, max_error_rate: float, max_p95: float | None) -> dict | None:
    """The highest step that held (no problems) before the first one that didn't, or None."""
    best = None
    for step in summary["steps"]:
        if problems(step, max_error_rate, max_p95):
            break
        best = step
    return best


# ---------------------------------------------------------------- Datadog peak RPS

def dd_region(region: str) -> str:
    if region not in DD_REGION:
        raise ValueError(f"no Datadog region tag known for {region} (known: {', '.join(DD_REGION)}); pass --dd-region")
    return DD_REGION[region]


def peak_queries(service: str, tag: str) -> list[str]:
    if service not in PEAK_QUERIES:
        raise ValueError(f"no Datadog RPS query for {service} (known: {', '.join(PEAK_QUERIES)}); add it to PEAK_QUERIES in unbxdtools/loadtest.py")
    return [q.replace("{region}", tag) for q in PEAK_QUERIES[service]]


def peak_rps(queries: list[str], start: int, end: int, rollup_s: int = 300, chunk_days: int = 4) -> dict:
    """Peak of the summed queries' `rollup_s`-second average RPS between two epoch times (chunked so Datadog keeps
    the rollup): {peak_rps, at, rollup_s, points}. On an `.as_rate()` count, rollup(sum, N) is the average rate over N
    seconds (it matches Datadog's own default rollup); rollup(avg, N) would undercount by N / the flush interval.
    Shorter windows peak higher (NER europe-west1, a day: 1-min 2.5k, 5-min 1.9k, 20-min 0.8k RPS)."""
    from unbxdtools import datadog

    totals: dict[int, float] = {}
    t = start
    while t < end:
        stop = min(end, t + chunk_days * 86400)
        for q in queries:
            data = datadog.get("/api/v1/query", {"from": t, "to": stop, "query": f"{q}.rollup(sum, {rollup_s})"})
            for series in data.get("series", []):
                for ts, value in series.get("pointlist", []):
                    if value is not None:
                        totals[int(ts) // 1000] = totals.get(int(ts) // 1000, 0.0) + value
        t = stop
    if not totals:
        return {"peak_rps": None, "at": None, "rollup_s": rollup_s, "points": 0}
    at = max(totals, key=totals.get)
    return {"peak_rps": totals[at], "at": at, "rollup_s": rollup_s, "points": len(totals)}


# ---------------------------------------------------------------- sizing

def size(peak: float, per_pod: float, growth_pct: float = 0.0, headroom: float = 1.2, min_replicas: int = 2,
         current_replicas: int | None = None) -> dict:
    """Replicas for peak × (1 + growth) at `per_pod` RPS a pod sustains, with `headroom` on top."""
    if per_pod <= 0:
        raise ValueError("--per-pod must be > 0 (a pod's sustained RPS, from `unbxd loadtest stress`)")
    target = peak * (1 + growth_pct / 100)
    replicas = max(min_replicas, math.ceil(target * headroom / per_pod))
    out = {"peak_rps": peak, "growth_pct": growth_pct, "target_rps": target, "per_pod_rps": per_pod, "headroom": headroom,
           "replicas": replicas, "per_pod_at_target": target / replicas}
    if current_replicas:
        out["current_replicas"] = current_replicas
        out["per_pod_now"] = peak / current_replicas
    return out


# ---------------------------------------------------------------- gitops replicas

def _first_doc(path: Path) -> dict:
    import yaml

    for doc in yaml.safe_load_all(path.read_text()):
        if isinstance(doc, dict):
            return doc
    return {}


def _replicas(doc: dict) -> int | None:
    if "replicaCount" in doc:
        return doc["replicaCount"]
    return (doc.get("spec") or {}).get("replicas") if isinstance(doc.get("spec"), dict) else None


def gitops_rows(service: str, root: Path, since: str | None = None, match: str | None = None) -> list[dict]:
    """Replicas, autoscaling and resources of `service` in every gitops cluster (clusters/*/env/*/service/<service>.yaml);
    with `since` (a git ref), also the replicas at that ref."""
    rows = []
    for path in sorted(root.glob(f"clusters/*/env/*/service/{service}.yaml")):
        cluster, team = path.parts[-5], path.parts[-3]
        if match and match not in cluster:
            continue
        doc = _first_doc(path)
        auto = doc.get("autoscaling") or {}
        res = doc.get("resources") or {}
        row = {
            "cluster": cluster, "team": team, "replicas": _replicas(doc),
            "hpa": f"{auto.get('minReplicas')}-{auto.get('maxReplicas')}" if auto.get("enabled") else None,
            "cpu": f"{(res.get('requests') or {}).get('cpu', '-')}/{(res.get('limits') or {}).get('cpu', '-')}",
            "memory": f"{(res.get('requests') or {}).get('memory', '-')}/{(res.get('limits') or {}).get('memory', '-')}",
            "file": str(path.relative_to(root)),
        }
        if since:
            row["replicas_then"] = _replicas_at(root, since, row["file"])
        rows.append(row)
    return rows


def _replicas_at(root: Path, ref: str, rel: str) -> int | None:
    import yaml

    got = subprocess.run(["git", "-C", str(root), "show", f"{ref}:{rel}"], check=False, capture_output=True, text=True)
    if got.returncode:
        return None
    for doc in yaml.safe_load_all(got.stdout):
        if isinstance(doc, dict):
            return _replicas(doc)
    return None


def gitops_age(root: Path) -> str | None:
    got = subprocess.run(["git", "-C", str(root), "log", "-1", "--format=%h %cr"], check=False, capture_output=True, text=True)
    return got.stdout.strip() or None
