#!/usr/bin/env python3
"""Disposable S3 fault proxy and negative qualification client.

The proxy always connects to the throwaway in-cluster SeaweedFS service.
It never logs paths, query strings, headers, bodies, or credentials.
"""
import hashlib
import http.client
import http.server
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

UPSTREAM = "seaweedfs.object-store.svc"
CUT = 3 * 1024 * 1024
ROWS = 12000


class Failed(RuntimeError):
    pass


def require(value, message):
    if not value:
        raise Failed(message)


class Proxy(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def close_client(self):
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def forward(self):
        upstream = http.client.HTTPConnection(UPSTREAM, 8333, timeout=120)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            require(not self.headers.get("Transfer-Encoding"), "unsupported chunked request")
            upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
            for key, value in self.headers.items():
                if key.lower() not in ("connection", "proxy-connection", "expect"):
                    upstream.putheader(key, value)
            upstream.putheader("Connection", "close")
            upstream.endheaders()
            cut_up = (
                self.server.mode == "upload" and self.command == "PUT"
                and "qualification-interrupted" in self.path and length > CUT
            )
            sent = 0
            while sent < length:
                chunk = self.rfile.read(min(65536, length-sent, CUT-sent if cut_up else length))
                require(bool(chunk), "request ended early")
                upstream.send(chunk)
                sent += len(chunk)
                if cut_up and sent == CUT:
                    print(f"CUT_UPLOAD bytes={sent}", flush=True)
                    self.close_client()
                    return
            response = upstream.getresponse()
            self.send_response_only(response.status, response.reason)
            for key, value in response.getheaders():
                if key.lower() not in ("connection", "transfer-encoding", "keep-alive"):
                    self.send_header(key, value)
            self.send_header("Connection", "close")
            self.end_headers()
            if self.command == "HEAD":
                return
            body_length = response.getheader("Content-Length")
            fault_object = self.command == "GET" and 200 <= response.status < 300 and "/backup/" in self.path
            cut_down = self.server.mode == "download" and fault_object and int(body_length or 0) > CUT
            tamper = self.server.mode == "tamper" and fault_object and int(body_length or 0) > 0
            received = 0
            while True:
                chunk = response.read(min(65536, CUT-received) if cut_down else 65536)
                if not chunk:
                    break
                if tamper and received == 0:
                    chunk = bytes([chunk[0] ^ 1]) + chunk[1:]
                    print("TAMPER_DOWNLOAD byte=0", flush=True)
                self.wfile.write(chunk)
                self.wfile.flush()
                received += len(chunk)
                if cut_down and received == CUT:
                    print(f"CUT_DOWNLOAD bytes={received}", flush=True)
                    self.close_client()
                    return
        except (OSError, http.client.HTTPException, Failed, ValueError) as exc:
            print("PROXY-ERROR", type(exc).__name__, flush=True)
            self.close_client()
        finally:
            upstream.close()
            self.close_connection = True

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward


def serve(mode):
    require(mode in ("upload", "download", "tamper"), "invalid fault mode")
    server = http.server.ThreadingHTTPServer(("0.0.0.0", 8333), Proxy)
    server.mode = mode
    print(f"PROXY-READY {mode}", flush=True)
    server.serve_forever()


def payload(i):
    # 1024 printable characters with varying pseudorandom data. No customer
    # data and no real credentials are used to generate this fixture.
    return "".join(hashlib.sha256(f"{i}:{j}".encode()).hexdigest() for j in range(16))


def fixture(action, cluster):
    import pycubrid
    host = f"{cluster}-rw.{os.environ['POD_NAMESPACE']}.svc"
    conn = pycubrid.connect(host=host, port=33000, database="appdb", user="dba",
                            password=os.environ["DBA_PASSWORD"])
    try:
        cursor = conn.cursor()
        if action == "seed":
            cursor.execute("CREATE TABLE refusal_fixture (id INT PRIMARY KEY, payload VARCHAR(1024))")
            conn.commit()
            for i in range(1, ROWS+1):
                cursor.execute(f"INSERT INTO refusal_fixture VALUES ({i}, '{payload(i)}')")
                if i % 100 == 0:
                    conn.commit()
            conn.commit()
        cursor.execute("SELECT id, payload FROM refusal_fixture ORDER BY id")
        rows = [tuple(row) for row in cursor.fetchall()]
        require(rows == [(i, payload(i)) for i in range(1, ROWS+1)], "fixture rows differ")
        checksum = hashlib.sha256("".join(f"{i}|{v}\n" for i, v in rows).encode()).hexdigest()
        print(f"FIXTURE-OK {cluster} rows={len(rows)} digest={checksum}", flush=True)
    finally:
        conn.close()


def occupied(token_file, manifest_uri, member):
    token = open(token_file, encoding="utf-8").read().strip()
    uri = urllib.parse.urlparse(manifest_uri)
    require(uri.scheme == "s3" and uri.path.endswith("/manifest.json"), "bad artifact URI")
    prefix = uri.path.lstrip("/").removesuffix("/manifest.json")
    request = {
        "database":"appdb", "bucket":uri.netloc, "prefix":prefix,
        "expectedCubridVersion":"11.4", "expectedMember":member,
        "targetDir":"/var/lib/cubrid/databases",
        "stagingDir":"/var/lib/cubrid/restore-staging/occupied-refusal",
    }
    def call(path, method="GET", body=None):
        headers = {"Authorization":"Bearer "+token}
        if body is not None:
            headers.update({"Content-Type":"application/json","Idempotency-Key":"qualification-occupied"})
        req = urllib.request.Request("http://127.0.0.1:19090"+path, method=method,
                                     headers=headers, data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(req, timeout=20) as res:
            return res.status, json.load(res)
    status, op = call("/v1/restore/prepare", "POST", request)
    require(status == 202 and bool(op.get("id")), "occupied test operation not admitted for checked refusal")
    for _ in range(120):
        _, res = call("/v1/operations/"+urllib.parse.quote(op["id"],safe=""))
        if res.get("state") in ("Failed", "Completed"):
            break
        time.sleep(2)
    require(res.get("state") == "Failed" and "already holds" in res.get("failureReason","")
            and not res.get("restored"), "occupied target not refused for its existing database")
    print(json.dumps({"state":res["state"],"failureReason":res["failureReason"],"id":res["id"]}), flush=True)
    print("OCCUPIED-TARGET-REFUSED", flush=True)


if __name__ == "__main__":
    try:
        if sys.argv[1] == "proxy":
            serve(sys.argv[2])
        elif sys.argv[1] in ("seed", "read"):
            fixture(sys.argv[1], sys.argv[2])
        elif sys.argv[1] == "occupied":
            occupied(*sys.argv[2:])
        else:
            raise Failed("unknown action")
    except Exception as exc:
        print("REFUSAL-CHECK-FAILED", type(exc).__name__,
              str(exc) if isinstance(exc, Failed) else "", flush=True)
        sys.exit(1)
