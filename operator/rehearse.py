"""Run inside a loopback-only network namespace. The fixture records actual HTTP calls."""
import json
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

class Peer(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, value):
        raw = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def handle_call(self):
        s = self.server
        s.calls.append((self.command,self.path))
        assert self.headers["Authorization"] == "Bearer fixture"
        if self.path == "/v1/files":
            data = self.rfile.read(int(self.headers["Content-Length"]))
            row = json.loads(re.search(rb'({"custom_id".*})\n',data)[1])
            s.marker = row["custom_id"]
            assert row["body"] == {"input":"Reply with the word blue.","model":"gpt-6-luna","max_output_tokens":64,"reasoning":{"effort":"none"},"store":False}
            assert b"172800" in data
            self.send(dict(object="file",id="file-in"))
        elif self.path.startswith("/v1/batches"):
            if self.path == "/v1/batches":
                body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert body == dict(input_file_id="file-in",endpoint="/v1/responses",completion_window="24h",metadata={"run":s.marker},output_expires_after={"anchor":"created_at","seconds":172800})
            terminal = sum(m=="GET" for m,p in s.calls)>=2
            self.send(dict(object="batch",id="batch-one",created_at=1,input_file_id="file-in",endpoint="/v1/responses",
                           completion_window="24h",metadata={"run":s.marker},status="completed" if terminal else "in_progress",
                           output_file_id="file-out" if terminal else None))
        elif self.path == "/v1/files/file-out/content":
            self.send(dict(custom_id=s.marker,response=dict(status_code=200,body=dict(model="gpt-6-luna",status="completed",
                output=[dict(type="message",role="assistant",content=[dict(type="output_text",text="blue")])],
                usage=dict(input_tokens=12,output_tokens=1)))))
        else:
            assert self.command=="DELETE" and self.path in ["/v1/files/file-in","/v1/files/file-out"]
            self.send({"object":"file","id":self.path.split("/")[-1],"deleted":True})
    do_GET = do_POST = do_DELETE = handle_call

with tempfile.TemporaryDirectory() as work, HTTPServer(("127.0.0.1",0),Peer) as peer:
    peer.calls=[]
    threading.Thread(target=peer.serve_forever,daemon=True).start()
    journal=Path(work)/"journal"
    cmd=[sys.executable,str(Path(__file__).with_name("run.py")),str(journal),sys.argv[1],"--port",str(peer.server_port)]
    assert subprocess.run(cmd).returncode==75
    assert subprocess.run(cmd).returncode==75
    assert len(peer.calls)==3
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE calls SET sent=sent-3601 WHERE op='retrieve'")
    subprocess.run(cmd,check=True)
    subprocess.run(cmd,check=True)
    assert [m for m,p in peer.calls]==["POST","POST","GET","GET","GET","DELETE","DELETE"]
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE calls SET reply=NULL WHERE op='create'")
    assert subprocess.run(cmd).returncode!=0 and len(peer.calls)==7
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE calls SET reply=? WHERE op='delete' AND tag='file-out'",
                   (json.dumps({"id":"foreign","object":"file","deleted":True}).encode(),))
        db.execute("UPDATE calls SET reply=(SELECT reply FROM calls WHERE op='retrieve' ORDER BY sent LIMIT 1) WHERE op='create'")
    assert subprocess.run(cmd).returncode!=0 and len(peer.calls)==7
    print("PASS restart, polling interval, two confirmed deletions, completed restart, ambiguous creation")
