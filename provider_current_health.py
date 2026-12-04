"""Validate current outage availability independently of council enrichment."""
from provider_map_feeds import MAP_URLS, ARCGIS_URLS
from provider_snapshot_cache import MAX_BACKUP_AGE_SECONDS, timestamp
from write_provider_council_counts import ENERGEX_API, ERGON_TEXT, count, current_stamp


def validate_current(provider, data, now):
    if data.get("status") != "ok":
        raise ValueError(data.get("error") or "Current outage feed unavailable")
    basis = data.get("basis")
    sources = ({MAP_URLS[provider], ARCGIS_URLS[provider]} if basis == "map" else
               {ENERGEX_API if provider == "Energex" else ERGON_TEXT} if basis == "council" else set())
    if data.get("source_url", "").rstrip("/") not in {url.rstrip("/") for url in sources}:
        raise ValueError("Current outage source is not a verified provider feed")
    current_stamp(timestamp(data.get("source_updated_utc")).timestamp(), now)
    if not -300 <= (now - timestamp(data.get("fetched_utc"))).total_seconds() <= MAX_BACKUP_AGE_SECONDS:
        raise ValueError("Current outage collection is expired or future-dated")
    count(data.get("event_count"))
    count(data.get("total_customers"))


def current_errors(manifest, now, features=None):
    errors = dict(manifest.get("provider_fetch_errors") or {})
    current = manifest.get("provider_current_status")
    counts = manifest.get("provider_council_counts") or {}
    for name, key in (("Energex", "energex"), ("Ergon", "ergon")):
        if current is not None:
            try:
                validate_current(name, current.get(name) or {}, now)
                data = current[name]
                if data["basis"] == "map":
                    mapped = (manifest.get("provider_map_status") or {}).get(name) or {}
                    if (mapped.get("status") != "ok" or mapped.get("source_updated_utc") != data["source_updated_utc"]
                            or count(mapped.get("feature_count")) != count(data["event_count"])):
                        raise ValueError("Current outage set does not match its complete map extract")
                if features is not None:
                    rows = [row["properties"] for row in features
                            if row.get("properties", {}).get("provider_code") == "au.qld." + key
                            and row["properties"].get("outage_type") == "unplanned"]
                    ids = [row.get("outage_id") for row in rows]
                    if (len(rows) != count(data["event_count"]) or len(set(ids)) != len(ids)
                            or any(not isinstance(value, str) or not value for value in ids)
                            or sum(count(row.get("affected_customers")) for row in rows) != count(data["total_customers"])):
                        raise ValueError("Published outage records do not match their verified source")
            except (ValueError, TypeError, KeyError, OverflowError) as error:
                errors[name] = str(error)
        data = counts.get(key) or {}
        if data.get("status") in ("ok", "partial"):
            try:
                if sum(count(row["affected_customers"]) for row in data.get("rows", [])) != count(data.get("total_customers")):
                    raise ValueError("Published council totals are inconsistent")
                if current is None or (current.get(name) or {}).get("basis") == "council":
                    current_stamp(timestamp(data.get("source_updated_utc")).timestamp(), now)
                    if data.get("retained") and not -300 <= (now - timestamp(data.get("fetched_utc"))).total_seconds() <= MAX_BACKUP_AGE_SECONDS:
                        raise ValueError("Retained provider snapshot is too old")
                    if current is not None and data["total_customers"] != current[name]["total_customers"]:
                        raise ValueError("Current text-feed total does not match its council snapshot")
            except (ValueError, TypeError, KeyError, OverflowError) as error:
                errors[key + " council counts"] = str(error)
        elif current is None:
            errors[key + " council counts"] = data.get("error") or "Council counts unavailable"
    if int(manifest.get("provider_fetch_error_count") or 0) and not errors:
        errors["Provider collection"] = "A provider failure was recorded"
    return errors
