"""Validate the distributors' current, unplanned public map extracts.

The extract's publisher timestamp applies even to an empty feature collection.
Never turn an access error, malformed response or old extract into zero outages.
"""
from datetime import datetime, timezone
import json
import math

from write_provider_council_counts import count, current_stamp, fetch_text


MAP_URLS = {
    "Energex": "https://www.energex.com.au/static/PRD/ex_map_current_unplanned.geojson",
    "Ergon": "https://www.ergon.com.au/static/PRD/ee_map_current_unplanned.geojson",
}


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


def load_map_feed(provider, fetch=fetch_text, now=None):
    payload = json.loads(fetch(MAP_URLS[provider]))
    if (not isinstance(payload, dict) or payload.get("type") != "FeatureCollection"
            or payload.get("company") != provider or payload.get("state") != "Current"
            or not isinstance(payload.get("features"), list)):
        raise ValueError(f"Invalid {provider} current outage map extract")
    updated = current_stamp(payload.get("extracted"), now or datetime.now(timezone.utc))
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
