import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from provider_map_feeds import MAP_URLS
from write_provider_council_counts import ENERGEX_API, ERGON_TEXT, fetch_text, request_url


class ProviderTransportTests(unittest.TestCase):
    def test_canonical_reads_remove_obsolete_overrides_and_preserve_council_filters(self):
        requests = []

        def open_url(request, **_options):
            requests.append(request)
            response = MagicMock()
            response.__enter__.return_value.read.return_value = b"public outage data"
            return response

        urls = [ERGON_TEXT + "?SQ_SESSION_MODE=read_only_async&_=old",
                ENERGEX_API + "council?council=&SQ_SESSION_MODE=read_only_async&_=old",
                ENERGEX_API + "search?council=Scenic+Rim+Regional",
                MAP_URLS["Energex"], MAP_URLS["Ergon"],
                "https://example.com/unrelated?_=keep&SQ_SESSION_MODE=keep"]
        with patch("write_provider_council_counts.urlopen", side_effect=open_url), \
                patch.dict("os.environ", {"OUTAGE_RELAY_URL": ""}):
            for url in urls + urls:
                self.assertEqual(fetch_text(url), "public outage data")
        self.assertEqual([r.full_url for r in requests[:6]], [r.full_url for r in requests[6:]])
        for request in requests[:5]:
            query = parse_qs(urlsplit(request.full_url).query, keep_blank_values=True)
            self.assertNotIn("_", query)
            self.assertNotIn("SQ_SESSION_MODE", query)
            self.assertEqual(request.get_header("Origin"), "https://" + urlsplit(request.full_url).netloc)
        self.assertEqual(requests[0].full_url, ERGON_TEXT)
        self.assertEqual(parse_qs(urlsplit(requests[1].full_url).query, keep_blank_values=True)["council"], [""])
        self.assertEqual(parse_qs(urlsplit(requests[2].full_url).query)["council"], ["Scenic Rim Regional"])
        self.assertEqual(requests[5].full_url, urls[5])

    def test_explicit_access_refusal_stays_an_error(self):
        error = HTTPError(ERGON_TEXT, 403, "Forbidden", {}, None)
        with patch("write_provider_council_counts.urlopen", side_effect=error) as opener:
            with self.assertRaises(HTTPError):
                fetch_text(ERGON_TEXT)
        self.assertEqual(opener.call_count, 1)

    def test_relay_routes_only_known_sources_and_keeps_search_filters(self):
        with patch.dict("os.environ", {"OUTAGE_RELAY_URL": "https://relay.example"}):
            self.assertEqual(request_url(MAP_URLS["Energex"]), "https://relay.example/v1/energex/map")
            self.assertEqual(request_url(MAP_URLS["Ergon"]), "https://relay.example/v1/ergon/map")
            self.assertEqual(request_url(ENERGEX_API + "summary"), "https://relay.example/v1/energex/summary")
            self.assertEqual(request_url(ENERGEX_API + "council?council="), "https://relay.example/v1/energex/councils")
            self.assertEqual(request_url(ERGON_TEXT), "https://relay.example/v1/ergon/councils")
            self.assertEqual(request_url(ENERGEX_API + "search?council=Scenic+Rim+Regional"),
                             "https://relay.example/v1/energex/search?council=Scenic+Rim+Regional")
            self.assertEqual(request_url("https://example.com/private"), "https://example.com/private")
            with self.assertRaises(ValueError):
                request_url(ENERGEX_API + "summary?unexpected=parameter")

    def test_relay_base_rejects_insecure_or_credential_urls(self):
        for relay in ("http://relay.example", "https://user:secret@relay.example", "https://relay.example?key=secret"):
            with patch.dict("os.environ", {"OUTAGE_RELAY_URL": relay}), self.assertRaises(ValueError):
                request_url(MAP_URLS["Energex"])


if __name__ == "__main__":
    unittest.main()
