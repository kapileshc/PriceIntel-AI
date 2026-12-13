"""Build, verify, or export an offline PriceIntel dataset."""
import argparse
import csv
import gzip
import json
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from .generate import populate
from .quality import validate


def snapshot(db, directory, seed, rows):
    checks = validate(db, rows)
    metrics = dict(status='PASS', seed=seed, transactions=rows, currency='USD',
                   synthetic=True, checks=checks)
    (directory/'quality.json').write_text(json.dumps(metrics,indent=2)+'\n',encoding='utf-8')
    result = db.execute("""
      WITH loss AS (
        SELECT s.month,s.region,p.category,count(*) AS below_cost,
               sum(s.quantity*(h.cost_cents-s.selling_price_cents)) AS loss
        FROM sales s JOIN pricing_history h USING(sku,region,month) JOIN products p USING(sku)
        WHERE s.selling_price_cents < h.cost_cents GROUP BY 1,2,3
      )
      SELECT m.month,m.region,m.category,sum(m.transactions) AS orders,sum(m.units) AS units,
        sum(m.revenue_cents) AS revenue,sum(m.gross_profit_cents) AS profit,
        sum(m.discount_cents) AS discount,sum(m.units*m.market_cents) AS benchmark,
        coalesce(l.below_cost,0) AS exceptions,coalesce(l.loss,0) AS shortfall
      FROM summary m LEFT JOIN loss l USING(month,region,category)
      GROUP BY m.month,m.region,m.category,l.below_cost,l.loss ORDER BY 1,2,3
    """)
    names = [c[0] for c in result.description]
    data = [dict(zip(names,row)) for row in result]
    with (directory/'monthly_summary.csv').open('w',encoding='utf-8',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=names)
        writer.writeheader()
        writer.writerows(data)
    template = Path(__file__).with_name('report.html').read_text(encoding='utf-8')
    report = template.replace('__ROWS__',json.dumps(data,separators=(',',':')).replace('<','\\u003c'))
    (directory/'report.html').write_text(report,encoding='utf-8')
    return checks


def build(out, rows, seed):
    if out.exists():
        raise FileExistsError(f'{out} already exists. Choose a fresh output directory.')
    out.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        stage = Path(tmp)/'stage'
        stage.mkdir()
        with closing(sqlite3.connect(stage/'pricing.sqlite')) as db:
            populate(db,rows,seed)
            checks = snapshot(db,stage,seed,rows)
        stage.rename(out)
    return checks


def export(db, dest):
    dest.mkdir(parents=True,exist_ok=False)
    for table in ('regions','products','customers','competitors','pricing_history',
                  'competitor_prices','sales','inventory','predictions','monthly_pricing'):
        result = db.execute(f'SELECT * FROM {table}')
        with gzip.open(dest/f'{table}.csv.gz','wt',encoding='utf-8',newline='') as f:
            writer = csv.writer(f)
            writer.writerow([c[0] for c in result.description])
            writer.writerows(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command',required=True)
    create = commands.add_parser('build',help='Generate and validate in a new directory')
    create.add_argument('--out',type=Path,default=Path('build'))
    create.add_argument('--rows',type=int,default=1_000_000)
    create.add_argument('--seed',type=int,default=42)
    for name in ('verify','export'):
        sub = commands.add_parser(name)
        sub.add_argument('--source',type=Path,default=Path('sample'))
        if name == 'export':
            sub.add_argument('--out',type=Path,default=Path('exports'))
    args = parser.parse_args()
    if args.command == 'build':
        checks = build(args.out,args.rows,args.seed)
    else:
        baseline = json.loads((args.source/'quality.json').read_text(encoding='utf-8'))
        uri = (args.source/'pricing.sqlite').resolve().as_uri()+'?mode=ro'
        with closing(sqlite3.connect(uri,uri=True)) as db:
            checks = validate(db,baseline['transactions'])
            if checks != baseline['checks']:
                raise ValueError('Metrics differ from the saved quality report')
            if args.command == 'export':
                export(db,args.out)
    print(f"PASS | {len(checks)} checks | {checks['sales']:,} transactions | "
          f"USD {checks['reconciled_revenue_cents']/100:,.2f} revenue")


if __name__ == '__main__':
    main()
