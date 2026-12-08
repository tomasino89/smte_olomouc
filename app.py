import json
import time
from datetime import datetime
from pathlib import Path
from threading import Lock
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent
REGISTRY = "https://iot.citiq.cloud/public-sensors/api/gis-feed/"
TRAFFIC = "https://iot.citiq.cloud/portal/api/v2/view/dopravni-senzory-olomouc/"
cache = {}
lock = Lock()

def read(url):
    with urlopen(url, timeout=45) as response:
        return json.load(response)

def profiles(registry):
    points = []
    for feature in registry["features"]:
        p = feature["properties"]
        if (feature["geometry"]["type"] != "Point" or p.get("feature_type") != "traffic_profile"
                or p.get("company_name") != "Statutární město Olomouc"):
            continue
        slots = [s for s in p.get("slots",[]) if s.get("status")=="INSTALLED" and s.get("device_name")]
        slot = min(slots,key=lambda s:(s.get("lane") or "ZZ",s["device_name"]),default={})
        attrs = dict(profil=str(p["id"]),nazev=p["name"],smer=slot.get("lane"),senzor=slot.get("device_name"))
        points.append(dict(type="Feature",geometry=feature["geometry"],properties=attrs))
    if not points:
        raise ValueError("Registr neobsahuje olomoucké profily.")
    return dict(type="FeatureCollection",features=points)

def join(points,traffic,now):
    query=traffic["query_params"]
    if query["window"]!="15m" or query["agg_func"]!="sum":
        raise ValueError("Změna časové agregace API")
    streams={f["properties"]["senzor"]:{} for f in points["features"]}
    for device in traffic["results"]:
        rows=streams.get(device["object_name"])
        if rows is None:
            continue
        for metric in device["measurements"]:
            if metric["key"]!="device_summary_cars_sum":
                continue
            for entry in metric["values"]:
                p=entry["point"]
                stamp=int(datetime.fromisoformat(p["time"].replace("Z","+00:00")).timestamp())
                if stamp<=now and stamp%900==0 and p["value"] is not None and p["value"]>=0:
                    rows[stamp]=int(p["value"])
    stamps=[t for rows in streams.values() for t in rows]
    if not stamps:
        raise ValueError("Pro vybrané senzory chybí měření.")
    last=max(stamps)
    for f in points["features"]:
        a=f["properties"]
        rows=streams[a["senzor"]]
        cur,prev=rows.get(last),rows.get(last-900)
        a.update(auta15=cur,pred15=prev,auta30=cur+prev if None not in (cur,prev) else None,
                 cas_utc=datetime.utcfromtimestamp(last).isoformat()+"Z")
    points["stamp"]=last
    return points

def current():
    with lock:
        if time.time()>=cache.get("next",0):
            try:
                points=json.loads((ROOT/"profily.geojson").read_text(encoding="utf8"))
                cache["data"]=join(points,read(TRAFFIC),time.time())
                cache["error"]=False
                cache["next"]=time.time()+240
            except Exception as exc:
                print("CITIQ:",exc,flush=True)
                cache["error"]=True
                cache["next"]=time.time()+45
        if "data" not in cache:
            cache["data"]=json.loads((ROOT/"profily.geojson").read_text(encoding="utf8"))
        return dict(cache["data"],error=cache["error"])

def application(environ,start_response):
    path=environ["PATH_INFO"]
    status="200 OK"
    mime="text/html"
    if path=="/":
        body=(ROOT/"index.html").read_bytes()
    elif path=="/data.geojson":
        mime="application/geo+json"
        try:
            body=json.dumps(current(),ensure_ascii=False).encode()
        except RuntimeError:
            status="503 Service Unavailable"
            body=b'{"error":true}'
    else:
        status="404 Not Found"
        body=b""
    start_response(status,[("Content-Type",mime+"; charset=utf-8"),("Cache-Control","no-store")])
    return [body]

if __name__=="__main__":
    from wsgiref.simple_server import make_server
    print("http://127.0.0.1:8765/",flush=True)
    make_server("127.0.0.1",8765,application).serve_forever()
