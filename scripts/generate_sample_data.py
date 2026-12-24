"""
Sinh dữ liệu mẫu có CÙNG CẤU TRÚC với bộ Kaggle "Craigslist Used Cars" (vehicles.csv)
để chạy thử pipeline khi chưa tải dữ liệu thật. Chỉ dùng thư viện chuẩn của Python.

  python scripts/generate_sample_data.py --rows 200000 --out data/vehicles_sample.csv

Dữ liệu có cố ý chứa "rác" giống dữ liệu thật: giá $0/$1/giá ảo, thiếu năm/odometer,
mô tả nhiều dòng có dấu phẩy và dấu nháy, tin đăng trùng lặp.
"""
import argparse
import csv
import math
import random
import sys
from datetime import datetime, timedelta

COLUMNS = ["id", "url", "region", "region_url", "price", "year", "manufacturer", "model", "condition",
           "cylinders", "fuel", "odometer", "title_status", "transmission", "VIN", "drive", "size", "type",
           "paint_color", "image_url", "description", "county", "state", "lat", "long", "posting_date", "seller_type"]

# hãng: (trọng số, hệ số giá hãng, [(model, giá mới cơ bản, kiểu dáng, trọng số)])
CATALOG = {
    "ford": (17, 1.00, [("f-150 xlt", 42000, "pickup", 30), ("escape se", 27000, "SUV", 14), ("explorer", 36000, "SUV", 12),
                        ("mustang gt", 34000, "coupe", 9), ("focus", 19000, "sedan", 10), ("fusion", 23000, "sedan", 10),
                        ("f-250 super duty", 52000, "truck", 8), ("edge", 32000, "SUV", 7)]),
    "chevrolet": (13, 0.98, [("silverado 1500", 41000, "pickup", 30), ("equinox", 27000, "SUV", 14), ("malibu", 23000, "sedan", 12),
                             ("tahoe", 52000, "SUV", 10), ("camaro", 30000, "coupe", 7), ("cruze", 19000, "sedan", 9),
                             ("colorado", 30000, "pickup", 8), ("impala", 28000, "sedan", 6)]),
    "toyota": (11, 1.10, [("camry", 26000, "sedan", 22), ("corolla", 21000, "sedan", 20), ("rav4", 28000, "SUV", 18),
                          ("tacoma", 33000, "pickup", 16), ("tundra", 42000, "pickup", 8), ("highlander", 37000, "SUV", 9),
                          ("prius", 26000, "hatchback", 7), ("4runner", 39000, "SUV", 8)]),
    "honda": (7, 1.05, [("civic", 22000, "sedan", 30), ("accord", 27000, "sedan", 28), ("cr-v", 28000, "SUV", 22),
                        ("pilot", 36000, "SUV", 10), ("odyssey", 34000, "mini-van", 8), ("fit", 17000, "hatchback", 5)]),
    "nissan": (6, 0.88, [("altima", 25000, "sedan", 30), ("sentra", 19000, "sedan", 20), ("rogue", 27000, "SUV", 25),
                         ("frontier", 28000, "pickup", 12), ("maxima", 35000, "sedan", 7), ("pathfinder", 33000, "SUV", 6)]),
    "jeep": (5, 1.02, [("wrangler unlimited", 38000, "SUV", 35), ("grand cherokee", 40000, "SUV", 35),
                       ("cherokee", 29000, "SUV", 15), ("compass", 25000, "SUV", 10), ("liberty", 24000, "SUV", 5)]),
    "ram": (5, 1.03, [("1500", 42000, "pickup", 60), ("2500", 50000, "truck", 28), ("3500", 55000, "truck", 12)]),
    "gmc": (4, 1.04, [("sierra 1500", 45000, "pickup", 50), ("acadia", 36000, "SUV", 20), ("yukon", 58000, "SUV", 18),
                      ("terrain", 28000, "SUV", 12)]),
    "bmw": (4, 1.00, [("3 series", 43000, "sedan", 40), ("x5", 62000, "SUV", 25), ("x3", 45000, "SUV", 20),
                      ("5 series", 56000, "sedan", 15)]),
    "dodge": (3, 0.92, [("charger", 32000, "sedan", 35), ("challenger", 33000, "coupe", 25),
                        ("grand caravan", 28000, "mini-van", 25), ("durango", 37000, "SUV", 15)]),
    "mercedes-benz": (3, 0.98, [("c-class", 44000, "sedan", 40), ("e-class", 57000, "sedan", 25), ("gle", 60000, "SUV", 20),
                                ("glc", 46000, "SUV", 15)]),
    "hyundai": (3, 0.90, [("elantra", 20000, "sedan", 35), ("sonata", 24000, "sedan", 30), ("tucson", 26000, "SUV", 20),
                          ("santa fe", 30000, "SUV", 15)]),
    "subaru": (3, 1.05, [("outback", 30000, "wagon", 35), ("forester", 28000, "SUV", 30), ("impreza", 21000, "sedan", 20),
                         ("crosstrek", 25000, "SUV", 15)]),
    "volkswagen": (3, 0.90, [("jetta", 21000, "sedan", 40), ("passat", 25000, "sedan", 25), ("golf", 23000, "hatchback", 20),
                             ("tiguan", 28000, "SUV", 15)]),
    "kia": (3, 0.92, [("optima", 23000, "sedan", 30), ("soul", 19000, "hatchback", 25), ("sorento", 29000, "SUV", 25),
                      ("sportage", 25000, "SUV", 20)]),
    "lexus": (2, 1.15, [("rx 350", 47000, "SUV", 45), ("es 350", 42000, "sedan", 35), ("is 250", 38000, "sedan", 20)]),
    "audi": (2, 0.97, [("a4", 41000, "sedan", 40), ("q5", 45000, "SUV", 35), ("a6", 52000, "sedan", 15), ("q7", 58000, "SUV", 10)]),
    "cadillac": (1.5, 0.85, [("escalade", 80000, "SUV", 40), ("cts", 47000, "sedan", 35), ("srx", 40000, "SUV", 25)]),
    "mazda": (1.5, 0.95, [("mazda3", 21000, "sedan", 40), ("cx-5", 28000, "SUV", 40), ("mazda6", 25000, "sedan", 20)]),
    "tesla": (1, 1.20, [("model 3", 45000, "sedan", 60), ("model s", 85000, "sedan", 25), ("model y", 52000, "SUV", 15)]),
    "mitsubishi": (1, 0.80, [("outlander", 26000, "SUV", 50), ("lancer", 19000, "sedan", 50)]),
    "volvo": (1, 0.88, [("xc90", 55000, "SUV", 50), ("s60", 40000, "sedan", 50)]),
}

STATES = {"ca": 1.06, "fl": 1.00, "tx": 1.01, "ny": 1.02, "oh": 0.95, "mi": 0.96, "or": 1.03, "wa": 1.05, "pa": 0.97,
          "nc": 0.99, "wi": 0.95, "co": 1.04, "tn": 0.98, "va": 1.00, "il": 0.97, "id": 1.02, "az": 1.01, "nj": 1.00,
          "ma": 1.01, "mn": 0.96, "ga": 0.99, "ia": 0.94, "in": 0.95, "ok": 0.97, "sc": 0.98, "mt": 1.03, "ks": 0.95,
          "al": 0.97, "ky": 0.96, "ak": 1.10, "hi": 1.12, "nv": 1.02, "ut": 1.04, "nm": 0.99, "ar": 0.96, "md": 1.00}
CONDITIONS = [("excellent", 1.00, 24), ("good", 0.93, 30), ("like new", 1.07, 5), ("fair", 0.72, 3), ("new", 1.15, 0.5),
              ("salvage", 0.42, 0.3), ("", 1.0, 37)]
TITLES = [("clean", 1.00, 95), ("rebuilt", 0.74, 1.8), ("salvage", 0.55, 1), ("lien", 0.95, 0.4), ("missing", 0.8, 0.2),
          ("parts only", 0.3, 0.05), ("", 1.0, 1.5)]
COLORS = ["white", "black", "silver", "blue", "red", "grey", "green", "custom", "brown", "yellow", "orange", "purple", ""]
COLOR_W = [18, 15, 10, 7, 7, 6, 2, 2, 1.5, 0.5, 0.5, 0.2, 30]
PHRASES = ["Runs great", "One owner", "No accidents", "Clean title, in hand", "New tires", "Must see!",
           'Ask for "Mike"', "Financing available, all credit welcome", "Cold A/C", "Well maintained, all records",
           "Price is firm", "Call or text"]


def pick(items, weights):
    return random.choices(items, weights=weights, k=1)[0]


def make_row(i, start_date):
    manu = pick(list(CATALOG), [v[0] for v in CATALOG.values()])
    _, brand_factor, models = CATALOG[manu]
    model, base, car_type, _ = pick(models, [m[3] for m in models])
    posting = start_date + timedelta(seconds=random.randint(0, 31 * 24 * 3600))
    age = min(30, max(0, int(random.gammavariate(2.2, 3.6))))
    year = posting.year - age
    odometer = max(50, int(random.lognormvariate(math.log(max(age, 0.6) * 11500), 0.35)))

    cond, cond_f, _ = pick(CONDITIONS, [c[2] for c in CONDITIONS])
    title, title_f, _ = pick(TITLES, [t[2] for t in TITLES])
    state = random.choice(list(STATES))
    is_truck = car_type in ("pickup", "truck")
    if manu == "tesla":
        fuel = "electric"
    elif model == "prius":
        fuel = "hybrid"
    else:
        fuel = pick(["gas", "diesel", "hybrid", "other", ""], [85, 12 if is_truck else 2, 1, 4, 1])
    fuel_f = {"diesel": 1.18, "electric": 1.05, "hybrid": 1.03}.get(fuel, 1.0)
    transmission = pick(["automatic", "manual", "other", ""], [80, 6, 13, 1])
    trans_f = {"manual": 0.95, "other": 1.12}.get(transmission, 1.0)  # 'other' trên Craigslist thường là xe mới của đại lý
    drive = pick(["4wd", "fwd", "rwd", ""], [70, 2, 8, 20] if is_truck or car_type == "SUV" else [8, 55, 12, 25])
    drive_f = 1.07 if drive == "4wd" else 1.0
    cylinders = "" if manu == "tesla" else pick(["4 cylinders", "6 cylinders", "8 cylinders", "other", ""],
                                                [10, 25, 45, 1, 19] if is_truck else [45, 25, 5, 1, 24])

    seller = pick(["dealer", "owner"], [74, 26])
    seller_f = 1.10 if seller == "dealer" else 1.0
    depreciation = 0.86 ** min(age, 8) * 0.92 ** max(0, age - 8)
    mileage = math.exp(-0.0000032 * odometer)
    price = (base * brand_factor * depreciation * mileage * cond_f * title_f * fuel_f * trans_f * drive_f
             * seller_f * STATES[state] * random.lognormvariate(0, 0.17))
    price = int(round(max(price, 800), -1))

    # Dữ liệu "rác" giống thực tế
    r = random.random()
    if r < 0.04:
        price = random.choice([0, 1, 1234, 99999999, 123456789])
    elif r < 0.05:
        price = random.choice([500, 700, 900])
    year_s = f"{year}.0" if random.random() > 0.004 else ""
    odo_s = f"{odometer}.0" if random.random() > 0.01 else random.choice(["", "0.0", "9999999.0"])

    desc = ", ".join(random.sample(PHRASES, 3))
    if random.random() < 0.25:
        desc += f"\n{year} {manu.title()} {model.title()}\nMiles: {odometer:,}\nPrice: ${price:,}"

    return [7300000000 + i, f"https://example.craigslist.org/cto/d/{7300000000 + i}.html", state + " area",
            f"https://{state}.craigslist.org", price, year_s, manu if random.random() > 0.03 else "", model,
            cond, cylinders, fuel, odo_s, title, transmission, "", drive,
            pick(["full-size", "mid-size", "compact", "sub-compact", ""], [15, 8, 4, 1, 72]), car_type if random.random() > 0.2 else "",
            pick(COLORS, COLOR_W), "", desc, "", state, round(random.uniform(25, 48), 4), round(random.uniform(-123, -70), 4),
            posting.strftime("%Y-%m-%dT%H:%M:%S-0500"), seller]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--out", default="data/vehicles_sample.csv")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # console Windows (cp1252)
    random.seed(args.seed)
    start = datetime(2021, 4, 4)

    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        last = None
        for i in range(args.rows):
            row = last[:] if last and random.random() < 0.05 else make_row(i, start)  # 5% tin đăng lại
            row[0] = 7300000000 + i
            w.writerow(row)
            last = row
    print(f"Đã ghi {args.rows:,} dòng vào {args.out}")


if __name__ == "__main__":
    main()
