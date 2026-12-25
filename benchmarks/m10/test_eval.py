import csv
import json
from pathlib import Path
import unittest
import numpy as np
from metrics import METHODS, baseline, metrics, score, time_segments
from prepare import H, N, START, STOP


class Units(unittest.TestCase):
    def test_fixed_window(self):
        self.assertEqual(STOP-START-H+1,5845)
        self.assertEqual(START-H,5748)
        self.assertEqual(START+5844+H-1,STOP-1)

    def test_metric_and_mask(self):
        y = np.array([[[[1,2],[3,4]]]],dtype=float)
        p = np.array([[[[4,1],[2,98]]]],dtype=float)
        t,s = score(p,y,np.array([[[[1,1],[1,0]]]],bool))
        np.testing.assert_array_equal(t[0,0],s.sum(0))
        a,b = map(metrics,t[0,0])
        self.assertEqual((a['count'],a['mae'],a['wmape_pct'],a['bias']),(2,2,100,1))
        self.assertAlmostEqual(a['rmse'],np.sqrt(5),places=5)
        self.assertEqual((b['count'],b['mae'],b['bias']),(1,1,-1))

    def test_no_future(self):
        a = np.array([START])
        t = a[:,None]+np.arange(H)
        x = np.arange(STOP,dtype=float)[:,None,None]
        x[START:] = np.nan
        profile = np.arange(672)[:,None,None]
        for m,offset in zip(METHODS[:4],[1,96,672,1680]):
            got = baseline(m,x,profile,a,t)
            expected = a[:,None]-1 if m=='Persistence' else t-offset
            np.testing.assert_equal(got[:,:,0,0],expected)
        np.testing.assert_equal(baseline('HistoricalAverage',x,profile,a,t)[:,:,0,0],t%672)

    def test_peak(self):
        np.testing.assert_equal(time_segments(np.array([27,28,38,39,70,82,83,5*96+28]))['peak'],
                                [False,True,True,False,True,True,False,False])


class Outputs(unittest.TestCase):
    def rows(self,name,target):
        with Path(__file__).with_name(name+'.csv').open(encoding='utf8') as f:
            return [r for r in csv.DictReader(f) if r['target']==target]

    def test_coverage_and_levels(self):
        data = json.loads(Path(__file__).with_name('coverage.json').read_text())
        for j,target in enumerate(('flow','occupancy')):
            rows = self.rows('levels',target)
            self.assertEqual(sum(int(r['unique_slots']) for r in rows),data['clean_slots'][j])
            self.assertEqual(sum(int(r['count']) for r in rows),int(self.rows('overall',target)[0]['count']))
            self.assertAlmostEqual(sum(float(r['squared_error_pct']) for r in rows),100,places=3)
            ids = {int(r['sensor_id']) for r in self.rows('sensors',target)}
            self.assertEqual(len(ids),4392)
            self.assertEqual(len(ids.union(data['excluded'][target])),N)

    def test_paired_probe(self):
        for target in ('flow','occupancy'):
            a,b = self.rows('probe',target)
            self.assertEqual((a['count'],a['windows'],b['windows']),(b['count'],'61','61'))
            self.assertEqual(a['mean_actual'],b['mean_actual'])

    def test_published_result(self):
        for target,ref in [('flow',45.15),('occupancy',1.89)]:
            m = next(r for r in self.rows('overall',target) if r['method']=='M10')
            self.assertAlmostEqual(float(m['mae']),ref,places=2)
            hs = self.rows('horizons',target)
            for h in range(15,181,15):
                group = [r for r in hs if int(r['minutes'])==h]
                self.assertCountEqual([r['method'] for r in group],METHODS)
                self.assertEqual(len({r['count'] for r in group}),1)
                self.assertEqual(min(group,key=lambda r:float(r['mae']))['method'],'M10')

    def test_weighted_totals(self):
        def read(name):
            with Path(__file__).with_name(name+'.csv').open(encoding='utf8') as f:
                return list(csv.DictReader(f))
        overall,horizons,segments,sensors=map(read,['overall','horizons','segments','sensors'])
        self.assertEqual(len(overall),12)
        self.assertEqual(len(horizons),144)
        for r in overall:
            def extract(rows):
                return [v for v in rows if v['target']==r['target'] and v['method']==r['method']]
            hs = extract(horizons)
            self.assertEqual([int(h['minutes']) for h in hs],list(range(15,181,15)))
            sets=[hs]+[[v for v in extract(segments) if v['segment'] in labels]
                       for labels in [('peak','offpeak'),('URB','other','M30'),('weekday','weekend')]]
            if r['method']=='M10':
                sets.append([v for v in sensors if v['target']==r['target']])
            for group in sets:
                count=sum(int(v['count']) for v in group)
                self.assertEqual(count,int(r['count']))
                for key in ['mae','bias','mean_actual','rmse']:
                    power = 2 if key=='rmse' else 1
                    val = (sum(int(v['count'])*float(v[key])**power for v in group)/count)**(1/power)
                    self.assertAlmostEqual(val,float(r[key]),places=5)
            self.assertAlmostEqual(float(r['mae'])/float(r['mean_actual'])*100,
                                   float(r['wmape_pct']),places=4)
        for target in ('flow','occupancy'):
            counts = [int(r['count']) for r in overall if r['target']==target]
            self.assertEqual(len(set(counts)),1)
            self.assertLess(counts[0],5845*H*N)


if __name__=='__main__':
    unittest.main()
