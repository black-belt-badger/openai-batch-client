"""One approval, one private journal. Restart with the identical command and journal."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
import uuid

LIMITS = dict(upload=1, create=1, retrieve=26, cancel=1, content=2, delete=3)
BODY = dict(model="gpt-6-luna", input="Reply with the word blue.",
            reasoning={"effort": "none"}, max_output_tokens=64, store=False)


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def execute(args):
    os.umask(0o077)
    lock = open(str(args.journal) + ".lock", "a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    mode = ["loopback", str(args.port)] if args.port else ["hosted"]
    db = sqlite3.connect(args.journal)
    db.execute("CREATE TABLE IF NOT EXISTS run(id TEXT, started INTEGER, identity TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS calls(op TEXT, tag TEXT, sent INTEGER, reply BLOB, PRIMARY KEY(op,tag))")
    identity = json.dumps([mode, digest(args.transport), digest(Path(__file__))])
    row = db.execute("SELECT * FROM run").fetchone()
    if not row:
        row = (uuid.uuid4().hex, int(time.time()), identity)
        with db:
            db.execute("INSERT INTO run VALUES(?,?,?)", row)
    marker, started, expected = row
    require(identity == expected, "driver, binary or destination changed")
    def call(op, tag, *params, payload=b""):
        cached = db.execute("SELECT reply FROM calls WHERE op=? AND tag=?", (op, tag)).fetchone()
        if cached:
            require(cached[0] is not None, "unconfirmed " + op + " attempt; reconcile journal")
            return cached[0]
        now = int(time.time())
        remaining = started + 26 * 3600 - now
        require(now >= started and remaining > 0, "wall clock outside approved window")
        used = db.execute("SELECT count(*) FROM calls WHERE op=?", (op,)).fetchone()[0]
        require(used < LIMITS[op], "request ceiling reached")
        with db:
            db.execute("INSERT INTO calls VALUES(?,?,?,NULL)", (op, tag, now))
        reply = subprocess.run([args.transport, *mode, op, *params], input=payload,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               timeout=min(remaining, 30), check=True).stdout
        with db:
            db.execute("UPDATE calls SET reply=? WHERE op=? AND tag=?", (reply, op, tag))
        return reply

    def safe_id(value):
        require(isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,200}", value), "invalid resource id")
        return value

    data = json.dumps(dict(custom_id=marker, method="POST", url="/v1/responses", body=BODY),
                      separators=(",", ":")).encode() + b"\n"
    require(len(data) <= 512, "input exceeds file limit")
    fid = safe_id(json.loads(call("upload", "", payload=data)))
    job = json.loads(call("create", "", fid, marker))
    jid = safe_id(job["id"])

    def validate(j):
        require((j["id"], j["input"], j["endpoint"], j["window"], j["metadata"]) ==
                (jid, fid, "/v1/responses", "24h", {"run": marker}), "job linkage mismatch")
        return j

    validate(job)
    polls = db.execute("SELECT tag,sent,reply FROM calls WHERE op='retrieve' ORDER BY sent,rowid").fetchall()
    if polls:
        require(polls[-1][2] is not None, "unconfirmed polling attempt")
        job = validate(json.loads(polls[-1][2]))
    if job["status"] in {"Validating", "InProgress", "Finalizing", "Cancelling"}:
        now = int(time.time())
        require(started <= now < started + 26 * 3600, "wall clock outside approved window")
        if now >= started + 86400 and job["status"] != "Cancelling":
            validate(json.loads(call("cancel", "", jid)))
        if polls and now < polls[-1][1] + 3600:
            return 75
        job = validate(json.loads(call("retrieve", str(len(polls)), jid)))
    if job["status"] in {"Validating", "InProgress", "Finalizing", "Cancelling"}:
        return 75
    require(job["status"] in {"Completed", "Expired", "Failed", "Cancelled"}, "unknown job status")
    results = list(dict.fromkeys(safe_id(x) for x in [job["output"], job["error"]] if x is not None))
    require(fid not in results, "result aliases input")
    lines = []
    for rid in results:
        lines.extend(call("content", rid, rid).splitlines())
    for rid in [fid, *results]:
        receipt = json.loads(call("delete", rid, rid))
        require((receipt.get("id"), receipt.get("object"), receipt.get("deleted") is True) ==
                (rid, "file", True), "unconfirmed file deletion")
    require(job["status"] == "Completed" and len(lines) == 1, "inconclusive job or result count")
    result = json.loads(lines[0])
    response = result["response"]
    answer = response["body"]
    require(result["custom_id"] == marker and not result.get("error") and response["status_code"] == 200 and
            answer["status"] == "completed" and answer["model"] == BODY["model"], "invalid result identity")
    output = [c for m in answer["output"] if m["type"] == "message" and m["role"] == "assistant"
              for c in m["content"]]
    require(len(output) == 1 and output[0]["type"] == "output_text" and
            output[0]["text"].strip().lower() == "blue", "unexpected answer")
    usage = answer["usage"]
    require(all(type(usage[k]) is int and 0 <= usage[k] <= lim for k,lim in
                [("input_tokens",128),("output_tokens",64)]), "usage outside quote")
    print(json.dumps(dict(answer="blue", usage=usage, deleted=len(results)+1,
                          calls=dict(db.execute("SELECT op,count(*) FROM calls GROUP BY op")))))
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("transport", type=Path)
    parser.add_argument("--port", type=int, help="numeric loopback fixture port")
    raise SystemExit(execute(parser.parse_args()))
