#!/usr/bin/env python3
"""Safe-output client for the disposable #126 standalone candidate check."""
import hashlib
import json
import os
import re
import socket
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

N = 3600


class QualificationFailure(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise QualificationFailure(message)


def marker(i):
    return hashlib.sha256(f"v01-qualification-{i}".encode()).hexdigest()


def expected(n):
    return [(i, marker(i)) for i in range(1, n + 1)]


def digest(rows):
    return hashlib.sha256("".join(f"{i}|{m}\n" for i, m in rows).encode()).hexdigest()


def connect(cluster, role, pw):
    import pycubrid
    return pycubrid.connect(
        host=f"{cluster}-{role}.{os.environ['POD_NAMESPACE']}.svc",
        port=33000 if role == "rw" else 33001, database="appdb", user="dba", password=pw,
    )


def auth(cluster, pw):
    for role in ("rw", "ro"):
        good = connect(cluster, role, pw)
        try:
            cur = good.cursor()
            cur.execute("SELECT 1")
            require(cur.fetchone()[0] == 1, "correct password did not read")
        finally:
            good.close()
        for label, value in (("empty", ""), ("wrong", "not-" + pw)):
            try:
                bad = connect(cluster, role, value)
                try:
                    bad.cursor().execute("SELECT 1")
                finally:
                    bad.close()
            except Exception as exc:
                require(
                    getattr(exc, "errno", None) == -171 or "password" in str(exc).lower(),
                    f"{role}: {label} login did not fail as a password refusal",
                )
                print(f"auth {cluster} {role} {label} refused", flush=True)
            else:
                raise QualificationFailure(f"{role}: {label} login accepted")
        print(f"auth {cluster} {role} correct accepted", flush=True)


def check_rows(conn, n, tail=False, role="unspecified"):
    phase = "cursor"
    try:
        # Explicitly release each read cursor instead of depending on
        # destructor/deferred-close behavior of the pinned driver.
        with conn.cursor() as cur:
            phase = "count-execute"
            cur.execute("SELECT COUNT(*), MAX(id) FROM qualification_ledger")
            phase = "count-fetch"
            count, maximum = cur.fetchone()
            require(count == n and maximum == n, "ledger count or max is incorrect")
            phase = "rows-execute"
            cur.execute(
                "SELECT id, marker FROM qualification_ledger"
                + (f" WHERE id > {max(0, n-20)}" if tail else "")
                + " ORDER BY id"
            )
            phase = "rows-fetch"
            rows = [tuple(row) for row in cur.fetchall()]
            want = expected(n)[-20:] if tail else expected(n)
            require(rows == want, "ledger content differs")
            phase = "cursor-close"
        phase = "commit-read"
        conn.commit()
        return rows
    except Exception:
        print(f"READ-FAILED role={role} acknowledged={n} phase={phase}", flush=True)
        raise


def workload(cluster, pw):
    auth(cluster, pw)
    rw, ro = connect(cluster, "rw", pw), connect(cluster, "ro", pw)
    phase = "create"
    i = 0
    try:
        cur = rw.cursor()
        cur.execute("CREATE TABLE qualification_ledger (id INT PRIMARY KEY, marker VARCHAR(64))")
        rw.commit()
        start = time.monotonic()
        for i in range(1, N + 1):
            due = start + i
            time.sleep(max(0, due - time.monotonic()))
            phase = "insert"
            cur.execute(f"INSERT INTO qualification_ledger VALUES ({i}, '{marker(i)}')")
            phase = "commit-write"
            rw.commit()  # never retry an ambiguous commit
            print(f"ack {i} {marker(i)} {time.monotonic()-start:.3f}", flush=True)
            if i % 30 == 0:
                phase = "periodic-rw"
                check_rows(rw, i, True, role="rw")
                phase = "periodic-ro"
                check_rows(ro, i, True, role="ro")
                print(f"periodic exact read rw+ro {i}", flush=True)
        elapsed = time.monotonic() - start
        require(elapsed >= 3600, "workload ran less than 60 minutes")
        phase = "final-rw"
        rows = check_rows(rw, N, role="rw")
        phase = "final-ro"
        require(check_rows(ro, N, role="ro") == rows, "source brokers disagree")
        print(f"WORKLOAD-OK acknowledged={N} elapsed={elapsed:.3f} digest={digest(rows)}", flush=True)
    except Exception:
        print(f"WORKLOAD-FAILED iteration={i} phase={phase}", flush=True)
        raise
    finally:
        ro.close()
        rw.close()


def verify(cluster, pw, write):
    auth(cluster, pw)
    rw, ro = connect(cluster, "rw", pw), connect(cluster, "ro", pw)
    try:
        rows = check_rows(rw, N, role="rw")
        require(check_rows(ro, N, role="ro") == rows, "broker digest differs")
        print(f"VERIFY-OK {cluster} rows={N} digest={digest(rows)}", flush=True)
        if write:
            cur = rw.cursor()
            cur.execute("CREATE TABLE qualification_restore_write (id INT PRIMARY KEY)")
            cur.execute("INSERT INTO qualification_restore_write VALUES (1)")
            rw.commit()
            cur = ro.cursor()
            cur.execute("SELECT id FROM qualification_restore_write")
            require([tuple(row) for row in cur.fetchall()] == [(1,)], "restored new write not read")
            print("RESTORED-WRITE-OK", flush=True)
    finally:
        ro.close()
        rw.close()


def http_auth(token_file):
    token = open(token_file, encoding="utf-8").read().strip()
    require(bool(token), "missing token")
    base = "http://127.0.0.1:19090"
    def call(method, path, header=None):
        headers = {} if header is None else {"Authorization": header}
        req = urllib.request.Request(base + path, headers=headers, method=method,
                                     data=b"{}" if method == "POST" else None)
        try:
            with urllib.request.urlopen(req, timeout=20) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as exc:
            return exc.code, json.load(exc)
    for path, wanted in (("/livez", {"status": "ok"}), ("/readyz", {"ready": True})):
        require(call("GET", path) == (200, wanted), f"{path} did not return only the status")
        print(f"{path} 200 status-only")
    for label, path, value in (
        ("no-token", "/v1/role", None),
        ("wrong-token", "/v1/role", "Bearer wrong"),
        ("basic", "/v1/role", "Basic Zm9v"),
        ("truncated", "/v1/role", "Bearer " + token[:-1]),
        ("query-only", "/v1/role?token=" + urllib.parse.quote(token, safe=""), None),
    ):
        require(call("GET", path, value)[0] == 401, f"{label} not refused")
        print(f"role {label} 401")
    for method, path in (
        ("POST", "/v1/shutdown"), ("POST", "/v1/backup"),
        ("POST", "/v1/restore/prepare"), ("POST", "/v1/ha/bootstrap"),
        ("POST", "/v1/rebuild/release"), ("GET", "/v1/dba-password"),
        ("GET", "/v1/operations"),
    ):
        require(call(method, path)[0] == 401, "unauthenticated endpoint not refused")
        print(f"{method} {path} 401")
    status, body = call("GET", "/v1/role", "Bearer " + token)
    require(status == 200, "valid token not accepted")
    print("role valid 200")
    status, body = call("POST", "/v1/ha/bootstrap", "Bearer " + token)
    require(status == 409 and "NotAnHAMember" in json.dumps(body),
            "standalone HA bootstrap not explicitly refused")
    print("HA bootstrap 409 NotAnHAMember")


def network_probe(ip):
    # A Timeout (not generic DNS or connection refusal) is required. The same
    # endpoint is positively checked by the runner's local port-forward.
    for _ in range(3):
        try:
            with socket.create_connection((ip, 9090), timeout=4):
                raise QualificationFailure("unrelated pod reached Instance Manager")
        except TimeoutError:
            print("unrelated pod -> member:9090 timed out", flush=True)
    print("NETWORKPOLICY-PROBE-OK", flush=True)


def main():
    action = sys.argv[1]
    if action == "http":
        http_auth(sys.argv[2])
    elif action == "network":
        network_probe(sys.argv[2])
    else:
        pw = os.environ["DBA_PASSWORD"]
        cluster = sys.argv[2]
        if action == "workload":
            workload(cluster, pw)
        elif action in ("verify", "restored"):
            verify(cluster, pw, action == "restored")
        else:
            raise QualificationFailure("unknown qualification action")


def safe_error_details(exc):
    # Only emit known fixed message tags, bounded exception class names,
    # numeric fields and pycubrid source function/line locations. Never
    # output arbitrary error text, file paths, stack source or local values.
    known = {
        "socket communication failed": "socket-communication",
        "connection lost during receive": "connection-lost",
        "prepared physical session changed during request": "session-changed",
        "prepared handle belongs to an earlier physical session": "stale-handle",
        "CAS session replaced after parameter binding; retry operation": "session-replaced",
        "malformed response from broker": "malformed-response",
        "CAS did not answer CHECK_CAS out of transaction and reconnecting failed": "cas-probe-reconnect-failed",
        "replacement CAS session failed CHECK_CAS": "replacement-cas-probe-failed",
        "failed to connect to CUBRID broker": "connect-failed",
        "failed to restore session state after reconnect": "restore-session-failed",
        "result set lost due to broker reconnect; re-execute the query to continue": "result-lost",
        "result set lost due to broker reconnect mid-fetch; re-execute the query to continue": "result-lost-mid-fetch",
    }
    driver_modules = {"connection.py", "cursor.py", "_connection_common.py",
                      "_cursor_common.py", "protocol.py", "packet.py"}
    fields = []
    seen = set()
    for depth in range(5):
        if exc is None or id(exc) in seen:
            break
        seen.add(id(exc))
        prefix = f"exception{depth}"
        typename = type(exc).__name__
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", typename):
            fields.append(f"{prefix}.type={typename}")
        for key in ("code", "errno"):
            value = getattr(exc, key, None)
            if type(value) is int:
                fields.append(f"{prefix}.{key}={value}")
        state = getattr(exc, "sqlstate", None)
        if isinstance(state, str) and re.fullmatch(r"[0-9A-Z]{5}", state):
            fields.append(f"{prefix}.sqlstate={state}")
        msg = getattr(exc, "msg", None)
        tag = known.get(msg, "unclassified") if isinstance(msg, str) else "unclassified"
        fields.append(f"{prefix}.class={tag}")
        frames = []
        for frame, line in traceback.walk_tb(exc.__traceback__):
            module = frame.f_globals.get("__name__", "")
            filename = os.path.basename(frame.f_code.co_filename)
            name = frame.f_code.co_name
            if (module.startswith("pycubrid.") and filename in driver_modules
                    and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", name)):
                frames.append(f"{filename}:{name}:{line}")
        if frames:
            fields.append(f"{prefix}.driver_frames={','.join(frames[-8:])}")
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return " ".join(fields)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Deliberately do not print exception strings from drivers/HTTP: a URL
        # or credential can otherwise appear in logs. Assertion messages above
        # are our own fixed strings and never interpolate a credential.
        print("QUALIFICATION-FAILED", type(exc).__name__, safe_error_details(exc),
              str(exc) if isinstance(exc, QualificationFailure) else "", file=sys.stderr, flush=True)
        sys.exit(1)

