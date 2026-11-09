#!/usr/bin/env python3
"""One logical request to Cruise Control, saved, then summarised.

  ./pr6/req.py <out.json> <GET|POST> '<endpoint>' [name=value ...]     values are percent-encoded here
  ./pr6/req.py <out.json> POST rebalance dryrun=true included_topics='lab-pr6-t0[1-4]'
  RAW='rebalance?dryrun=true&included_topics' ./pr6/req.py <out.json> POST    send a raw query (bare key, raw '+')

No cookie jar, so every logical request is a NEW HTTP session: Cruise Control maps (session, URL,
params) to an existing user task for 60 s, and a client that keeps cookies gets the FIRST answer
back for a repeated request. A 202 is polled with the User-Task-ID header (the async protocol;
ask.sh loops on 200 and is not used for that reason).
"""
import json, sys, time, urllib.error, urllib.parse, urllib.request
CC = "http://localhost:9090/kafkacruisecontrol"
def call(url, method, uid=None):
    req = urllib.request.Request(url, method=method)
    if uid:
        req.add_header("User-Task-ID", uid)
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return r.status, r.headers.get("User-Task-ID"), r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("User-Task-ID"), e.read().decode()
def main(a):
    import os
    out, method = a[0], a[1]
    if os.environ.get("RAW"):
        q = os.environ["RAW"]
    else:
        params = [x.split("=", 1) for x in a[3:]]
        q = a[2] + "?" + "&".join(f"{k}={urllib.parse.quote(v, safe='')}" for k, v in params + [["json", "true"]])
    url = f"{CC}/{q}"
    t0 = time.time()
    code, uid, body = call(url, method)
    n = 0
    while code == 202 and n < 100:
        time.sleep(3); n += 1
        code, _, body = call(url, method, uid)
    if code == 500 and "active user tasks" in body:
        time.sleep(60); code, uid, body = call(url, method)
    open(out, "w").write(body)
    print(f"  {method} {urllib.parse.unquote(q)[:160]}  -> HTTP {code} ({time.time() - t0:.1f}s)")
    return code
if __name__ == "__main__":
    sys.exit(0 if main(sys.argv[1:]) else 1)
