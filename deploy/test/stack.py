"""What the checks share: the API, the containers and waiting."""
import json, os, subprocess, sys, time, urllib.error, urllib.request, uuid

API = f"http://127.0.0.1:{os.environ.get('API_PORT', '8080')}/api/v1"
RUN = uuid.uuid4().hex[:6]


def call(method, path, body=None, refused=None):
    """Returns the answer. With refused, that status is the answer that is wanted."""
    req = urllib.request.Request(API + path, method=method, data=None if method == "GET" else json.dumps(body or {}).encode(),
                                 headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            if refused:
                sys.exit(f"FAILED: {method} {path} was accepted, want {refused}")
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 503 and method == "GET":
            raise  # A service is starting. until() asks again.
        if e.code == refused:
            return json.load(e)
        sys.exit(f"{method} {path}: {e.code} {e.read().decode()}")


def until(what, get, seconds=90):
    end, last = time.time() + seconds, None
    while time.time() < end:
        try:
            last = get()
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            last = "no answer"
        if last is True:
            return
        time.sleep(0.5)
    sys.exit(f"FAILED: {what} did not happen in {seconds} s. Last seen: {last}")


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def container(service):
    return docker("compose", "ps", "-aq", service)


def sink(sql):
    return docker("exec", container("postgres"), "psql", "-U", "streamops", "-d", "sink", "-Atc", sql)


def finished(run):
    r = call("GET", f"/generators/{run}")
    return r["state"] == "completed" or r["state"]


def expect(what, got, want):
    if got != want:
        sys.exit(f"FAILED: {what}: got {got}, want {want}")
    print(f"ok    {what}: {got}")
