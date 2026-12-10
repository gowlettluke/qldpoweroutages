import re, requests, concurrent.futures
from urllib.parse import urljoin, urlparse
from html.parser import HTMLParser
from xml.etree import ElementTree as ET
PAGE="https://www.essentialenergy.com.au/outages-and-faults/power-outages"
HEAD={"User-Agent":"Mozilla/5.0", "Accept":"*/*"}
class Scripts(HTMLParser):
    def __init__(self):
        super().__init__(); self.urls=[]
    def handle_starttag(self, tag, attrs):
        d=dict(attrs)
        if tag=="script" and d.get("src"):
            self.urls.append(urljoin(PAGE,d["src"]))
def get(url):
    try:
        r=requests.get(url,headers=HEAD,timeout=15)
        print("GET",url,r.status_code,r.headers.get("Content-Type"),len(r.content),flush=True)
        return r
    except Exception as e: print(type(e).__name__,str(e),flush=True)
def inspect(url):
    r=get(url)
    if r is None or not r.ok: return
    for m in list(re.finditer(r'(?i)(?:current\.kml|\.geojson|/api/|/webapi/|outage(?:tracker|map|s)?(?:/|Service|Data|Url|Endpoint)|get(?:active|current|future)?outages)',r.text))[:45]:
        excerpt=r.text[max(0,m.start()-90):m.end()+120]
        print("MATCH",url,re.sub(r'\s+',' ',excerpt),flush=True)
def kml(url):
    r=get(url)
    if r is None or not r.ok:return
    try:
        root=ET.fromstring(r.content)
        p=root.findall(".//{*}Placemark")
        print("KML",root.tag,"placemarks",len(p),"last modified",r.headers.get("Last-Modified"),"sample",ET.tostring(p[0],encoding="unicode")[:600] if p else "",flush=True)
    except Exception as e:print("NOT KML",str(e),flush=True)
def main():
    for url in ("https://essentialenergy.com.au/api/outagedata/current", "https://www.essentialenergy.com.au/api/outagedata/current"):
        response=get(url)
        if response is None or not response.ok: continue
        try:
            data=response.json()
            print("JSON",type(data).__name__,len(data),"headers", {k:response.headers.get(k) for k in ("Date","Age","Last-Modified","Cache-Control")},flush=True)
            if isinstance(data,list):
                from collections import Counter
                print("FIELD KEYS",Counter(k for row in data if isinstance(row,dict) for k in row),flush=True)
                print("TYPE STATUS",Counter((row.get("outageType"),row.get("status")) for row in data),flush=True)
                for row in data[:3]+[row for row in data if any(isinstance(v,list) and v for v in row.values())][:2]:
                    print("ROW",str(row)[:4500],flush=True)
            else: print("OBJECT",str(data)[:3000],flush=True)
        except Exception as exc: print("JSON error",str(exc),flush=True)
    urls=["https://www.essentialenergy.com.au/Assets/kmz/current.kml"+q for q in ("","?dFdLgoAP","?GTg3NudO")]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(kml,urls))
    r=get(PAGE)
    if r is None or not r.ok: return
    p=Scripts();p.feed(r.text)
    for m in list(re.finditer(r'(?i)(?:\.kml|\.geojson|/api/|/webapi/|data-[\w-]*(?:outage|url)|outage(?:tracker|map|s)?(?:/|Service|Data|Url|Endpoint))',r.text))[:75]:
        print("HTML",re.sub(r'\s+',' ',r.text[max(0,m.start()-90):m.end()+120]),flush=True)
    urls=[u for u in dict.fromkeys(p.urls) if urlparse(u).hostname in ("www.essentialenergy.com.au","essentialenergy.com.au")]
    print("SCRIPTS",urls,flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:list(pool.map(inspect,urls[:20]))
if __name__=="__main__":main()
