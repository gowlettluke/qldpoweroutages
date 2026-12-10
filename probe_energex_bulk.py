"""Check whether the public search API accepts an unfiltered council query."""
import json
from urllib.request import Request, urlopen
from urllib.parse import urlencode
from datetime import datetime, timezone
from write_provider_council_counts import ENERGEX_API, USER_AGENT, count, current_stamp
from collections import defaultdict

def fetch(path):
    url=ENERGEX_API+path
    with urlopen(Request(url,headers={"User-Agent":USER_AGENT,"Accept":"application/json","Cache-Control":"no-cache"}),timeout=15) as r:
        return json.load(r)["data"]

def run():
    before=fetch("summary")
    councils=fetch("council?council=")
    expected={r["name"]:count(r["customersAffected"]) for r in councils}
    print("Publisher",before["secondsSinceEpoch"],"published customers",before["totalCustomersAffected"],"councils",len(expected),flush=True)
    for path in ("search?council=", "search?council=&suburb=", "search"):
        try:
            rows=fetch(path)
            if not isinstance(rows,list): raise ValueError("not a row list")
            totals=defaultdict(int)
            identities=set()
            for row in rows:
                identity=(row["event"],row["council"],row.get("suburb"),row.get("postcode"))
                if identity in identities: raise ValueError("duplicate allocation")
                identities.add(identity)
                totals[row["council"]]+=count(row["customersAffected"])
            after=fetch("summary")
            current_stamp(after["secondsSinceEpoch"],datetime.now(timezone.utc))
            exact=(before["secondsSinceEpoch"]==after["secondsSinceEpoch"] and count(before["totalCustomersAffected"])==count(after["totalCustomersAffected"])==sum(totals.values()) and dict(totals)==expected)
            print(path,"rows",len(rows),"fields",sorted(rows[0]) if rows else [],"total",sum(totals.values()),"exact",exact,flush=True)
        except Exception as exc:
            print(path,type(exc).__name__,str(exc),flush=True)
if __name__=="__main__":
    try: run()
    except Exception as exc: print(type(exc).__name__,str(exc),flush=True)
