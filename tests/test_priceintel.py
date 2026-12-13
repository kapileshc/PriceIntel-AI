import csv
import gzip
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from priceintel.__main__ import build, export, snapshot
from priceintel.generate import populate
from priceintel.quality import CELLS, validate


class TestPricing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = sqlite3.connect(':memory:')
        cls.addClassCleanup(cls.db.close)
        populate(cls.db, 1003, 13)

    def setUp(self):
        self.db.execute('SAVEPOINT fixture')
        self.addCleanup(self.db.execute,'RELEASE fixture')
        self.addCleanup(self.db.execute,'ROLLBACK TO fixture')

    def test_months_with_no_sales(self):
        checks = validate(self.db,1003)
        self.assertEqual(checks['monthly_rows'], CELLS)
        empty = self.db.execute('SELECT COUNT(*) FROM summary WHERE units=0 AND realized_cents IS NULL')
        self.assertGreaterEqual(empty.fetchone()[0], CELLS-1003)

    def test_reproducibility(self):
        def rows(seed):
            with closing(sqlite3.connect(':memory:')) as db:
                populate(db,1003,seed)
                return db.execute('SELECT * FROM sales ORDER BY transaction_id').fetchall()
        expected = self.db.execute('SELECT * FROM sales ORDER BY transaction_id').fetchall()
        self.assertEqual(expected,rows(13))
        self.assertNotEqual(expected,rows(14))

    def test_invalid_inputs_do_not_publish(self):
        with tempfile.TemporaryDirectory() as path:
            dest = Path(path)/'bad'
            with self.assertRaises(ValueError):
                build(dest,0,10)
            self.assertFalse(dest.exists())
            with self.assertRaises(FileExistsError):
                build(Path(path),1,10)

    def test_one_sale(self):
        with closing(sqlite3.connect(':memory:')) as db:
            populate(db,1,42)
            self.assertEqual(validate(db,1)['reconciled_transactions'],1)

    def test_customer_must_belong_to_market(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("""UPDATE sales SET customer_id=(
                SELECT customer_id FROM customers WHERE region <> sales.region LIMIT 1
            ) WHERE transaction_id=1""")

    def test_reject_bad_date_or_quantity(self):
        for change in ("sale_date='2024-02-31'","quantity=0","selling_price_cents=-1"):
            with self.subTest(change=change), self.assertRaises(sqlite3.IntegrityError):
                self.db.execute(f'UPDATE sales SET {change} WHERE transaction_id=1')

    def test_duplicate_quote(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('INSERT INTO competitor_prices SELECT * FROM competitor_prices LIMIT 1')

    def test_missing_quote(self):
        self.db.execute("DELETE FROM competitor_prices WHERE sku='PI-1001' AND region='IN' AND competitor_id='A'")
        with self.assertRaisesRegex(ValueError,'competitor_prices'):
            validate(self.db,1003)

    def test_unbalanced_stock(self):
        self.db.execute("UPDATE inventory SET receipts=receipts+1 WHERE sku='PI-1001'")
        with self.assertRaisesRegex(ValueError,'stock_imbalances'):
            validate(self.db,1003)

    def test_excess_price(self):
        self.db.execute('UPDATE sales SET selling_price_cents=99999999 WHERE transaction_id=1')
        with self.assertRaisesRegex(ValueError,'invalid_sales'):
            validate(self.db,1003)

    def test_sales_rollup_and_export(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            checks = snapshot(self.db,root,13,1003)
            with (root/'monthly_summary.csv').open(encoding='utf-8',newline='') as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(sum(int(r['orders']) for r in rows),1003)
            self.assertEqual(sum(int(r['revenue']) for r in rows),checks['reconciled_revenue_cents'])
            self.assertNotIn('__ROWS__',(root/'report.html').read_text(encoding='utf-8'))
            export(self.db,root/'exports')
            with gzip.open(root/'exports/sales.csv.gz','rt',encoding='utf-8') as f:
                self.assertEqual(len(list(csv.DictReader(f))),1003)
