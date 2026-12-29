import unittest

from qld_power_outage_pipeline import LocalLgaBoundary, outage_polygon_lgas, geometry_bbox


def polygon(x1, y1, x2, y2, holes=()):
    return {"type": "Polygon", "coordinates": [
        [[x1,y1],[x2,y1],[x2,y2],[x1,y2],[x1,y1]], *holes]}


def boundary(name, geometry):
    return LocalLgaBoundary(name, None, geometry, geometry_bbox(geometry))


class SpatialLgaTests(unittest.TestCase):
    def setUp(self):
        self.boundaries = [boundary("Noosa Shire", polygon(0,0,1,1)),
                           boundary("Gympie Regional", polygon(1,0,2,1))]

    def test_single_and_boundary_touch(self):
        for geom in [polygon(.1,.1,.8,.8), polygon(.1,.1,1,.8)]:
            self.assertEqual(outage_polygon_lgas(geom,self.boundaries),
                             {"method":"polygon_intersection","lgas":["Noosa Shire"]})

    def test_cross_boundary_and_disjoint_parts(self):
        for geom in [polygon(.5,.1,1.5,.8),
                     {"type":"MultiPolygon","coordinates":[polygon(.1,.1,.2,.2)["coordinates"],polygon(1.1,.1,1.2,.2)["coordinates"]]}]:
            self.assertEqual(outage_polygon_lgas(geom,self.boundaries)["lgas"],
                             ["Gympie Regional","Noosa Shire"])

    def test_incomplete_invalid_point_or_hole_not_confirmed(self):
        invalid={"type":"Polygon","coordinates":[[[0,0],[1,1],[0,1],[1,0],[0,0]]]}
        for geom in [polygon(.5,.1,2.1,.8),invalid,{"type":"Point","coordinates":[.5,.5]},None]:
            self.assertIsNone(outage_polygon_lgas(geom,self.boundaries))
        hole=polygon(.3,.3,.7,.7)["coordinates"][0]
        self.assertIsNone(outage_polygon_lgas(polygon(.4,.4,.5,.5),[boundary("Noosa Shire",polygon(0,0,1,1,[hole]))]))
