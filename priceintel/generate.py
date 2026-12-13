"""Seeded pricing history, realized orders, and balanced inventory."""
import calendar
import random
import sqlite3
from pathlib import Path

REGIONS = {
    # Region name, price multiplier, relative demand
    'NA': ('North America', 1.05, 1.30),
    'EMEA': ('Europe, Middle East & Africa', 1.09, 1.10),
    'IN': ('India', .92, 1.12),
    'APAC': ('Asia Pacific excl. India', .99, .96),
    'LATAM': ('Latin America', .97, .72),
}
FAMILIES = {
    # Product, reference USD, mean price sensitivity, relative orders
    'Filtration': ('Oil filter', 56, 1.65, 1.8),
    'Hydraulics': ('Hydraulic pump', 1480, 1.20, .62),
    'Electrical': ('Alternator', 510, 1.40, .95),
    'Engine': ('Fuel injector', 340, 1.12, 1.00),
    'Undercarriage': ('Track roller', 790, 1.25, .75),
    'Wear parts': ('Bucket tooth', 125, 1.80, 1.35),
}
MONTHS = [f'{year}-{month:02d}-01' for year in range(2023, 2026) for month in range(1, 13)]
SEASON = (.85, .92, 1.08, 1.14, 1.16, 1.05, .98, .94, 1.02, 1.08, .96, .82)
PER_FAMILY = 20
PER_REGION = 1000


def dimensions(db, rng):
    db.executemany('INSERT INTO regions VALUES (?,?)', [(r,v[0]) for r,v in REGIONS.items()])
    db.executemany('INSERT INTO competitors VALUES (?,?)',
                   [('A','Synthetic supplier A'), ('B','Synthetic supplier B')])
    customers = {}
    for n, region in enumerate(REGIONS):
        customers[region] = []
        for i in range(PER_REGION):
            cid = n * PER_REGION + i + 1
            segment = rng.choice(('Dealer','Fleet','Independent','Independent'))
            db.execute('INSERT INTO customers VALUES (?,?,?)', (cid,region,segment))
            customers[region].append((cid,segment))
    products = []
    for n, (category,(name,usd,elasticity,volume)) in enumerate(FAMILIES.items(), 1):
        for i in range(1, PER_FAMILY + 1):
            sku = f'PI-{n}{i:03d}'
            base = round(100 * usd * rng.uniform(.65, 1.4))
            cost = round(base * rng.uniform(.52,.72))
            db.execute('INSERT INTO products VALUES (?,?,?,?,?)',
                       (sku, category, f'{name} {i:02d}',cost,base))
            products.append((sku,base,cost,elasticity,volume*rng.uniform(.5,1.6)))
    return customers, products


def offers(db, rng, products):
    """Quotes precede orders. The relative price changes the expected order mix."""
    for sku,base,cost,sensitivity,volume in products:
        for region,(_,factor,demand) in REGIONS.items():
            for t,month in enumerate(MONTHS):
                reference = base * factor * (1 + .002*t)
                promo = int(rng.random() < .13)
                price = round(reference * rng.uniform(.96,1.07) * (1-.09*promo))
                unit_cost = round(cost * (1 + .0024*t) * rng.uniform(.98,1.025))
                db.execute('INSERT INTO pricing_history VALUES (?,?,?,?,?,?)',
                           (sku,region,month,price,unit_cost,promo))
                quotes = [round(reference*rng.uniform(.92,1.08)) for _ in range(2)]
                for rival, quote in zip('AB',quotes):
                    db.execute('INSERT INTO competitor_prices VALUES (?,?,?,?,?)',
                               (sku,region,month,rival,quote))
                ratio = price / (sum(quotes)/2)
                weight = (volume*demand*SEASON[t%12]*(1+.004*t)*ratio**(-sensitivity)
                          *rng.uniform(.80,1.20))
                yield sku,region,month,price,weight


def populate(db, count=1_000_000, seed=42):
    if count < 1:
        raise ValueError('transactions must be positive')
    if sqlite3.sqlite_version_info < (3,31):
        raise RuntimeError('SQLite 3.31+ required')
    db.executescript(Path(__file__).with_name('schema.sql').read_text(encoding='utf-8'))
    rng = random.Random(seed)
    customers, products = dimensions(db, rng)
    cells = list(offers(db,rng,products))
    total = sum(row[-1] for row in cells)
    days = {m:calendar.monthrange(int(m[:4]),int(m[5:7]))[1] for m in MONTHS}
    stock, cumulative, tx = {}, 0., 0
    discounts = {'Dealer':.09,'Fleet':.055,'Independent':.015}
    batch = []
    insert = 'INSERT INTO sales VALUES (?,?,?,?,?,?,?)'
    for sku,region,month,price,weight in cells:
        # Cumulative rounding conserves the requested total, including small samples.
        cumulative += weight
        stop = round(count * cumulative / total)
        units = 0
        while tx < stop:
            tx += 1
            cid,segment = rng.choice(customers[region])
            qty = rng.randint(1, 3 if segment == 'Independent' else 8)
            discount = discounts[segment] + rng.uniform(-.01,.03)
            if rng.random() < .008:
                discount += .24  # exceptional concessions, deliberately visible to analysts
            net = round(price*(1-discount))
            day = rng.randint(1, days[month])
            batch.append((tx,f'{month[:8]}{day:02d}',sku,region,cid,qty,net))
            units += qty
            if len(batch) == 5000:
                db.executemany(insert,batch)
                batch.clear()
        opening = stock.get((sku,region),50)
        target = round(10 + units*rng.uniform(.15,.60))
        receipts = max(0, units + target - opening)
        closing = opening + receipts - units
        stock[sku,region] = closing
        db.execute('INSERT INTO inventory VALUES (?,?,?,?,?,?)',
                   (sku,region,month,opening,receipts,closing))
    db.executemany(insert,batch)
    db.execute('CREATE INDEX by_market ON sales(sku,region,month)')
    db.execute('CREATE INDEX by_date ON sales(sale_date)')
    db.commit()
