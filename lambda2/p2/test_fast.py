"""Test the opt-in reader with no database writes or access to the running server."""
from concurrent.futures import ThreadPoolExecutor
from unittest import TestCase,main
from unittest.mock import MagicMock,patch

from . import fast,serve
from lambda2.p6.test_cache import CacheTests,ReadAheadTests


class PublishedTests(TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.cursor = self.db.cursor.return_value.__enter__.return_value
        self.cursor.fetchone.return_value = (2,)
        self.reader = fast.PublishedReader()
        self.cfg = dict.fromkeys(serve.FEATURES,"mysql")
        self.connect = patch.object(serve,"connect",return_value=self.db).start()
        self.execute = patch.object(serve.Reader,"execute",side_effect=lambda sql,v: [(v[0],)]).start()
        self.render = patch.object(serve,"render",side_effect=lambda *a,mysql_reader,**kw:
                 mysql_reader.execute("SELECT ?",(a[-1],))).start()
        self.addCleanup(patch.stopall)

    def query(self,sid=1):
        return self.reader(self.cfg,None,"test",2,sid)

    def test_hits(self):
        self.query().clear()
        self.assertEqual(self.query(),[(1,)])
        self.assertEqual(self.execute.call_count,1)
        self.assertEqual(self.render.call_count,2)
        self.assertEqual(self.cursor.fetchone.call_count,2)
        self.assertEqual(self.db.rollback.call_count,1)
        self.assertEqual(self.reader.fast_reads,1)

    def test_change_during_miss(self):
        self.query()
        self.cursor.fetchone.side_effect=[(2,),(3,)]
        self.query(2)
        self.assertEqual(self.reader.rows.gen,3)
        self.assertEqual(self.reader.retries,1)
        self.assertEqual(self.db.rollback.call_count,2)
        self.assertNotIn(("SELECT ?",(1,)),self.reader.rows.entries)

    def test_hot_invalidation(self):
        self.query()
        self.cursor.fetchone.return_value=(3,)
        self.execute.side_effect=lambda *a: [(99,)]
        self.assertEqual(self.query(),[(99,)])
        self.assertEqual(self.reader.fast_reads,0)

    def test_no_stale_on_disconnect(self):
        self.query()
        self.cursor.fetchone.side_effect=OSError("offline")
        with self.assertRaises(OSError):
            self.query()
        self.assertFalse(self.reader.rows.entries)
        self.cursor.fetchone.side_effect=None
        self.assertEqual(self.query(),[(1,)])
        self.assertEqual(self.connect.call_count,2)

    def test_missing_publication(self):
        self.query()
        self.cursor.fetchone.return_value=None
        with self.assertRaises(ValueError):
            self.query()
        self.assertIsNone(self.reader.db)

    def test_parallel(self):
        with ThreadPoolExecutor(4) as pool:
            self.assertEqual(list(pool.map(self.query,[1,2]*20)),[[(1,)],[(2,)]]*20)
        self.assertEqual(self.execute.call_count,2)
        self.assertEqual(self.reader.fast_reads,38)
        self.assertEqual(self.reader.connections,1)

    def test_mixed(self):
        self.render.side_effect=None
        cfg = dict(self.cfg,forecast="sqlite")
        self.reader(cfg,None,"test",2,1)
        self.render.assert_called_once_with(cfg,None,"test",2,1)
        self.connect.assert_not_called()


if __name__=="__main__":
    main(verbosity=2)
