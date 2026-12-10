from playwright.sync_api import sync_playwright
from urllib.parse import urlsplit
import re
URL="https://www.essentialenergy.com.au/outages-and-faults/power-outages"
with sync_playwright() as p:
    browser=p.chromium.launch()
    page=browser.new_page()
    def response(r):
        if r.request.resource_type in ("xhr","fetch") or re.search(r'(?i)\.kml|\.geojson|outage',r.url):
            u=urlsplit(r.url)
            print("RESPONSE",r.status,u.scheme+"://"+u.netloc+u.path,"query parameter names",[q.split("=")[0] for q in u.query.split("&") if q],flush=True)
    page.on("response",response)
    try:
        result=page.goto(URL,wait_until="domcontentloaded",timeout=30000)
        print("PAGE",result.status,page.title(),flush=True)
        page.wait_for_timeout(8000)
        print("BODY",page.locator("body").inner_text()[:700],flush=True)
        if result.ok:
            for url in page.locator("script[src]").evaluate_all("(nodes)=>nodes.map(x=>x.src)"):
                print("SCRIPT",urlsplit(url)._replace(query="",fragment="").geturl(),flush=True)
    finally: browser.close()
