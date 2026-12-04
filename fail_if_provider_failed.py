import json
from datetime import datetime, timezone
from pathlib import Path
from provider_current_health import current_errors

manifest = json.loads(Path("data/run_manifest.json").read_text(encoding="utf-8"))
geojson = json.loads(Path("data/current_outages.geojson").read_text(encoding="utf-8"))
if geojson.get("type") != "FeatureCollection" or not isinstance(geojson.get("features"), list):
    raise SystemExit("Current outage GeoJSON is missing or invalid")
errors = current_errors(manifest, datetime.now(timezone.utc), geojson["features"])
if errors:
    print("One or more current outage feeds failed:")
    for provider, error in errors.items():
        print(f"- {provider}: {error}")
    raise SystemExit(1)

warnings = manifest.get("provider_fetch_warnings") or {}
if warnings:
    print("Current outage feeds verified. Council or location details delayed: " + ", ".join(sorted(warnings)))
else:
    print("All current outage feeds and council details verified.")
