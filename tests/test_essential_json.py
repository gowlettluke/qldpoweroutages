from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import patch, Mock
import unittest
import qld_power_outage_pipeline as p

ROW = {"incidentId":"INCD-308379-q","outageType":"Unplanned","subType":"SP",
       "status":"Current","reason":"Wires down","startTime":"2026-12-11T09:41:14+11:00",
       "endTime":None,"estimatedRestoreTime":None,"lastUpdated":"2026-12-11T09:44:20.753+11:00",
       "customersAffected":1,"additionalInfo":None,"link":None,"stormLevel":"Normal",
       "coordinates":[[152.49895,-31.72589]]}

class EssentialJsonTests(unittest.TestCase):
    def setUp(self):
        mock = patch.object(p,"utc_now",return_value=datetime(2026,12,10,23,0,tzinfo=timezone.utc))
        mock.start()
        self.addCleanup(mock.stop)

    def parse(self, payload):
        return p.parse_essential_json(payload,p.ESSENTIAL_ENERGY_JSON_URL)

    def test_captured_record_and_timezone(self):
        row = self.parse([ROW])[0]
        self.assertEqual(row.outage_id,"INCD-308379-q")
        self.assertEqual(row.outage_key,"au.qld.essentialenergy|unplanned|INCD-308379-q")
        self.assertEqual(row.affected_customers,1)
        self.assertEqual(row.start_utc,"2026-12-10T22:41:14Z")
        self.assertEqual(row.provider_data_as_of_utc,"2026-12-10T22:44:20Z")
        self.assertEqual(row.geometry,{"type":"Point","coordinates":[152.49895,-31.72589]})
        self.assertFalse(p.point_in_qld_fallback_polygon(row.centroid_lon,row.centroid_lat))

    def test_nullable_dates_and_multi_point(self):
        row = dict(ROW,startTime=None,coordinates=[[151,-28],[151.01,-28.01]])
        record = self.parse([row])[0]
        self.assertIsNone(record.start_utc)
        self.assertEqual(record.geometry["type"],"MultiPoint")
        self.assertTrue(p.point_in_qld_fallback_polygon(record.centroid_lon,record.centroid_lat))

    def test_closed_ring_and_planned(self):
        row = dict(ROW,outageType="Planned",coordinates=[[151,-28],[151.01,-28],[151,-28.01],[151,-28]])
        record = self.parse([row])[0]
        self.assertEqual(record.geometry["type"],"Polygon")
        self.assertFalse(p.is_unplanned_record(record))

    def test_invalid_payload_not_zero(self):
        for bad in ({},[None],[ROW,ROW],*[ [dict(ROW,**change)] for change in (
            {"customersAffected":-1},{"customersAffected":True},{"coordinates":[]},
            {"coordinates":[[-31,152]]},{"lastUpdated":None},{"status":"Unknown"},
            {"incidentId":""},{"lastUpdated":"2026-12-12T09:44:20+11:00"})]):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                self.parse(bad)
        self.assertEqual(self.parse([]),[])

    def test_default_url_and_http_failure(self):
        args=p.build_arg_parser().parse_args([])
        self.assertEqual(args.essential_url,p.ESSENTIAL_ENERGY_JSON_URL)
        with patch.object(p.requests,"get") as get:
            response=get.return_value
            response.raise_for_status.side_effect=p.requests.HTTPError("403 Forbidden")
            with self.assertRaises(p.requests.HTTPError):
                p.fetch_essential_energy(args.essential_url,20,False,"test","Australia/Sydney")

    def test_non_json_success_rejected(self):
        with patch.object(p.requests,"get") as get:
            get.return_value.headers={"Content-Type":"text/html"}
            with self.assertRaisesRegex(ValueError,"did not return JSON"):
                p.fetch_essential_energy(p.ESSENTIAL_ENERGY_JSON_URL,20,False,"test","Australia/Sydney")

if __name__ == "__main__":
    unittest.main()
