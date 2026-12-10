"""Validate the distributors' current, unplanned public map extracts.

The extract's publisher timestamp applies even to an empty feature collection.
Never turn an access error, malformed response or old extract into zero outages.
"""
from datetime import datetime, timezone
import json
import math
from urllib.parse import urlencode

from write_provider_council_counts import count, current_stamp, fetch_text


MAP_URLS = {
    "Energex": "https://www.energex.com.au/static/PRD/ex_map_current_unplanned.geojson",
    "Ergon": "https://www.ergon.com.au/static/PRD/ee_map_current_unplanned.geojson",
}
ARCGIS_URLS = {
    "Energex": "https://services.arcgis.com/bfVzktoY0OhzQCDj/ArcGIS/rest/services/VwEnergexOutages/FeatureServer/0",
    "Ergon": "https://services.arcgis.com/33eHbTVqo7gtiCE8/arcgis/rest/services/VwErgonOutages/FeatureServer/0",
}


def arcgis_extract(provider, fetch, now):
    """Use only a fresh, complete and stable snapshot of the official layer."""
    base = ARCGIS_URLS[provider]

    def read(path, **query):
        data = json.loads(fetch(base + path + "?" + urlencode(query)))
        if not isinstance(data, dict) or data.get("error"):
            raise ValueError("Official outage layer returned an error")
        return data

    def heartbeat(metadata):
        editing = metadata.get("editingInfo") or {}
        stamp = editing.get("dataLastEditDate", editing.get("lastEditDate"))
        if isinstance(stamp, bool) or not isinstance(stamp, (int, float)):
            raise ValueError("Official outage layer has no publisher heartbeat")
        return stamp, current_stamp(stamp / 1000, now)

    before = read("", f="json")
    stamp, updated = heartbeat(before)
    where = "TYPE = 'UNPLANNED'"
    identity = read("/query", where=where, returnIdsOnly="true", f="json")
    ids, field = identity.get("objectIds"), identity.get("objectIdFieldName")
    if (not isinstance(ids, list) or not isinstance(field, str) or not field
            or any(isinstance(i, bool) or not isinstance(i, int) for i in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError("Official outage layer returned invalid event identities")
    features, seen, expected = [], set(), set(ids)
    for offset in range(0, len(ids), 200):
        page = read("/query", objectIds=",".join(map(str, ids[offset:offset+200])),
                    outFields="*", returnGeometry="true", outSR="4326", f="geojson")
        if page.get("type") != "FeatureCollection" or not isinstance(page.get("features"), list) or page.get("exceededTransferLimit"):
            raise ValueError("Official outage layer returned an incomplete map page")
        for feature in page["features"]:
            oid = (feature.get("properties") or {}).get(field, feature.get("id"))
            if oid not in expected or oid in seen:
                raise ValueError("Official outage layer returned conflicting map identities")
            seen.add(oid)
            features.append(feature)
    after_ids = read("/query", where=where, returnIdsOnly="true", f="json").get("objectIds")
    after_stamp, _ = heartbeat(read("", f="json"))
    if seen != expected or not isinstance(after_ids, list) or set(after_ids) != expected or after_stamp != stamp:
        raise ValueError("Official outage layer changed during map collection")
    return {"type": "FeatureCollection", "company": provider, "state": "Current",
            "extracted": str(stamp / 1000), "features": features,
            "_source_url": base}, updated


def validate_geometry(geometry):
    if not isinstance(geometry, dict):
        raise ValueError("Missing outage map geometry")
    kind = geometry.get("type")
    if kind == "GeometryCollection":
        geometries = geometry.get("geometries")
        if not isinstance(geometries, list) or not geometries:
            raise ValueError("Empty outage map geometry")
        for part in geometries:
            validate_geometry(part)
        return
    depths = {"Point": 0, "Polygon": 2, "MultiPolygon": 3}
    if kind not in depths:
        raise ValueError("Unsupported outage map geometry")

    def coordinates(value, depth):
        if not isinstance(value, list) or not value:
            raise ValueError("Empty outage map coordinates")
        if depth:
            if depth == 1 and (len(value) < 4 or value[0] != value[-1]):
                raise ValueError("Invalid outage map polygon ring")
            for part in value:
                coordinates(part, depth - 1)
        elif (len(value) < 2 or any(isinstance(n, bool) or not isinstance(n, (int, float))
                                  or not math.isfinite(n) for n in value[:2])
              or not -180 <= value[0] <= 180 or not -90 <= value[1] <= 90):
            raise ValueError("Invalid outage map coordinates")

    coordinates(geometry.get("coordinates"), depths[kind])


def validate_extract(provider, payload, now):
    if (not isinstance(payload, dict) or payload.get("type") != "FeatureCollection"
            or payload.get("company") != provider or payload.get("state") != "Current"
            or not isinstance(payload.get("features"), list)):
        raise ValueError(f"Invalid {provider} current outage map extract")
    updated = current_stamp(payload.get("extracted"), now)
    seen = set()
    for feature in payload["features"]:
        if not isinstance(feature, dict) or feature.get("type") != "Feature":
            raise ValueError("Invalid outage map feature")
        properties = feature.get("properties")
        if not isinstance(properties, dict):
            raise ValueError("Missing outage map attributes")
        event = properties.get("EVENT_ID")
        if not isinstance(event, str) or not event.strip() or event in seen:
            raise ValueError("Missing or duplicate outage map event ID")
        seen.add(event)
        if properties.get("TYPE") != "UNPLANNED":
            raise ValueError("Unexpected outage type in unplanned map extract")
        count(properties.get("CUSTOMERS_AFFECTED"))
        validate_geometry(feature.get("geometry"))
    return payload, updated


def load_map_feed(provider, fetch=fetch_text, now=None):
    now = now or datetime.now(timezone.utc)
    # Prefer the official public ArcGIS layer, which has been more reliable
    # from hosted runners. Both sources must pass the same extract checks.
    try:
        payload, _ = arcgis_extract(provider, fetch, now)
        return validate_extract(provider, payload, now)
    except Exception as primary:
        try:
            payload, updated = validate_extract(provider, json.loads(fetch(MAP_URLS[provider])), now)
        except Exception as fallback:
            raise ValueError(f"{provider} official ArcGIS layer: {primary}; static extract fallback: {fallback}") from fallback
        payload["_source_url"] = MAP_URLS[provider]
        payload["_fallback_error"] = f"{type(primary).__name__}: {primary}"
        return payload, updated
