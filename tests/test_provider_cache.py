import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from provider_map_feeds import MAP_URLS
from write_provider_council_counts import ENERGEX_API, ERGON_TEXT, fetch_text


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
        with patch("write_provider_council_counts.urlopen", side_effect=error) as opener, \
                patch("write_provider_council_counts.browser_text", side_effect=error):
            with self.assertRaises(HTTPError):
                fetch_text(ERGON_TEXT)
        self.assertEqual(opener.call_count, 1)

    def test_browser_transport_retries_the_same_public_url_without_cache_keys(self):
        error = HTTPError(ERGON_TEXT, 403, "Forbidden", {}, None)
        with patch("write_provider_council_counts.urlopen", side_effect=error), \
                patch("write_provider_council_counts.browser_text", return_value="public data") as retry:
            self.assertEqual(fetch_text(ERGON_TEXT + "?SQ_SESSION_MODE=read_only_async&_=old"), "public data")
        self.assertEqual(retry.call_args.args[0], ERGON_TEXT)

    def test_unrelated_urls_and_rate_limits_do_not_use_the_fallback(self):
        for url, code in (("https://example.com/private", 403), (ERGON_TEXT, 429)):
            error = HTTPError(url, code, "Unavailable", {}, None)
            with patch("write_provider_council_counts.urlopen", side_effect=error), \
                    patch("write_provider_council_counts.browser_text") as retry:
                with self.assertRaises(HTTPError):
                    fetch_text(url)
            retry.assert_not_called()



if __name__ == "__main__":
    unittest.main()
