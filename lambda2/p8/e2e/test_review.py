import unittest
from .review import displays,folder,offsets


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        self.fid = "b"*64
        self.stream = "sim_e2e3_aabbddee"
        self.cuts = [200000,300000,299020]
        positions = dict(zip("012",self.cuts))
        self.report = dict(acknowledged=799020,partitions=positions,next_offsets=positions.copy())
        self.archive = dict(offsets=self.cuts.copy(),files={f"p{i}-0-{n-1}":"a"*64 for i,n in enumerate(self.cuts)})
        self.speed = dict(positions=positions.copy())
        self.data = dict(w3=[dict(state="published",forecast_id=self.fid,slots=12)],forecast_pending=[],
            monitor=dict(sinks=[dict(branch=s,id=self.fid,stream=self.stream,finished=123) for s in ("G06","G07")]),
            comparisons=[dict(state="match",delta=0,direct=dict(minutes=60)) for _ in range(3)])
        self.ui = dict(passed=True,stream=self.stream,fid=self.fid,errors=[],
            rows=[[None]*12,[None]*12,[["hour","60/60","0"] for _ in range(3)]],
            ui={"forecast-counts":self.fid[:8]+" G07 đã lưu cùng mã","observed-time":self.stream,"w3":"Đã phát"})

    def verify(self):
        offsets(self.report,dict(offsets=self.cuts),self.speed,self.archive)
        displays(self.stream,self.fid,self.data,self.ui)

    def test_consistent(self):
        self.verify()

    def test_wrong_name(self):
        for value in ("p8d1","e2e0","../e2e1","e2e1/../e2e2"):
            with self.assertRaises(ValueError):
                folder(value)

    def test_moved_offset_same_count(self):
        self.speed["positions"].update({"0":199999,"1":300001})
        self.assertRaises(ValueError,self.verify)

    def test_hole(self):
        self.archive["files"]["p0-1-199999"] = self.archive["files"].pop("p0-0-199999")
        self.assertRaises(ValueError,self.verify)

    def test_replayed_range(self):
        self.archive["files"]["p0-999-1000"] = "a"*64
        self.assertRaises(ValueError,self.verify)

    def test_queued_even_when_ui_says_published(self):
        self.data["w3"][0]["state"] = "queued"
        self.assertRaises(ValueError,self.verify)

    def test_other_forecast(self):
        self.data["monitor"]["sinks"][1]["id"] = "c"*64
        self.assertRaises(ValueError,self.verify)

    def test_unfinished_archive(self):
        self.data["monitor"]["sinks"][1]["finished"] = None
        self.assertRaises(ValueError,self.verify)

    def test_mixed_session(self):
        self.ui["stream"] = "sim_other"
        self.assertRaises(ValueError,self.verify)

    def test_missing_forecast(self):
        self.ui["rows"][1].pop()
        self.assertRaises(ValueError,self.verify)

    def test_incomplete_hour(self):
        self.data["comparisons"][1]["direct"]["minutes"] = 59
        self.assertRaises(ValueError,self.verify)

    def test_inconsistent_hour(self):
        self.data["comparisons"][2]["delta"] = 0.25
        self.assertRaises(ValueError,self.verify)

    def test_wrong_dom(self):
        self.ui["rows"][2][0][-1] = "1"
        self.assertRaises(ValueError,self.verify)
