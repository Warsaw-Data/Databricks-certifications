import base64
import collections
import csv
import datetime
import hashlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import types
import unittest


NOTEBOOK = (Path(__file__).resolve().parents[1] / "data-enginer associate cert" / "Serverless" / "Includes"
            / "_synthetic_data.py")


class Module:
    """Attribute access to the globals of the executed notebook (assignments are visible to its functions)."""

    def __init__(self, namespace):
        object.__setattr__(self, "_namespace", namespace)

    def __getattr__(self, name):
        try:
            return self._namespace[name]
        except KeyError:
            raise AttributeError(name) from None

    def __setattr__(self, name, value):
        self._namespace[name] = value


def load_module():
    source = "\n".join(line for line in NOTEBOOK.read_text(encoding="utf-8").splitlines()
                       if not line.startswith("# MAGIC"))
    namespace = {"__name__": "synthetic_data_under_test"}
    exec(compile(source, str(NOTEBOOK), "exec"), namespace)
    return Module(namespace)


def split_top_level(text):
    parts, depth, current = [], 0, ""
    for char in text:
        if char == "<":
            depth += 1
        elif char == ">":
            depth -= 1
        if char == "," and depth == 0:
            parts.append(current.strip())
            current = ""
        else:
            current += char
    if current.strip():
        parts.append(current.strip())
    return parts


def parse_type(text):
    text = text.strip()
    upper = text.upper()
    if upper.startswith("STRUCT<"):
        fields = []
        for part in split_top_level(text[len("STRUCT<"):-1]):
            name, field_type = part.split(":", 1)
            fields.append((name.strip().strip("`"), parse_type(field_type)))
        return ("struct", fields)
    if upper.startswith("ARRAY<"):
        return ("array", parse_type(text[len("ARRAY<"):-1]))
    return ("scalar", upper)


def parse_ddl(ddl):
    fields = []
    for part in split_top_level(ddl):
        name, field_type = part.split(None, 1)
        fields.append((name.strip("`"), parse_type(field_type)))
    return fields


def check_value(value, spec, where):
    if value is None:
        return
    kind, detail = spec
    if kind == "struct":
        assert isinstance(value, dict) and set(value) == {n for n, _ in detail}, f"{where}: bad struct {value!r}"
        for name, field_spec in detail:
            check_value(value[name], field_spec, f"{where}.{name}")
    elif kind == "array":
        assert isinstance(value, list), f"{where}: expected list, got {value!r}"
        for element in value:
            check_value(element, detail, where + "[]")
    else:
        expected = {"BIGINT": int, "INT": int, "DOUBLE": float, "STRING": str, "BINARY": bytes,
                    "TIMESTAMP": datetime.datetime}[detail]
        assert type(value) is expected, f"{where}: expected {detail}, got {value!r}"


class FakeWriter:
    def __init__(self, log, ddl, rows):
        self.log, self.ddl, self.rows, self.fmt = log, ddl, rows, None

    def mode(self, mode):
        assert mode == "overwrite"
        return self

    def format(self, fmt):
        self.fmt = fmt
        return self

    def save(self, path):
        self.log.append((path, self.fmt, self.ddl, len(self.rows)))


class FakeDataFrame:
    def __init__(self, log, ddl, rows):
        self.write = FakeWriter(log, ddl, rows)

    def coalesce(self, _):
        return self


class FakeSpark:
    """Validates every row against the DDL (arity, struct keys, python types) and records the writes."""

    def __init__(self):
        self.log = []

    def createDataFrame(self, rows, ddl):
        fields = parse_ddl(ddl)
        for number, row in enumerate(rows):
            assert len(row) == len(fields), f"row {number} has {len(row)} values for {len(fields)} columns of {ddl[:60]}"
            for value, (name, spec) in zip(row, fields):
                check_value(value, spec, name)
        return FakeDataFrame(self.log, ddl, rows)


class FakeDbutils:
    def __init__(self):
        self.fs = types.SimpleNamespace(rm=lambda path, recurse=False: shutil.rmtree(path, ignore_errors=True))


class SyntheticDataTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = load_module()
        cls.ecommerce = cls.m.build_ecommerce()

    def test_builders_are_deterministic(self):
        other = load_module()

        def digest(module):
            data = module.build_ecommerce()
            payload = json.dumps([data["events_hist"], data["sales_all"], data["users_30m"], data["transactions"],
                                  [r["value"].decode() for r in data["kafka_rows"]], module.build_retail_pipeline(),
                                  module.build_healthcare()[0], module.build_flights(), module.build_movies(),
                                  module.build_retail_org()], sort_keys=True, default=str)
            return hashlib.sha256(payload.encode()).hexdigest()

        self.assertEqual(digest(self.m), digest(other))

    def test_facts_match_documentation(self):
        self.assertEqual(set(self.m.DOCUMENTED_FACTS), set(self.m.DATASET_NAMES))
        for name in self.m.DATASET_NAMES:
            with self.subTest(name):
                self.assertEqual(self.m.dataset_facts(name), self.m.DOCUMENTED_FACTS[name])

    def test_unknown_dataset_is_rejected(self):
        with self.assertRaises(ValueError):
            self.m.dataset_facts("nope")
        with self.assertRaises(ValueError):
            self.m.generate_dataset(types.SimpleNamespace(paths=types.SimpleNamespace(datasets="x")), "nope")

    def test_catalog(self):
        self.assertEqual(len(self.m.ITEM_CATALOG), 12)
        self.assertEqual(sorted(self.m.PIVOT_ITEM_ORDER), sorted(self.m.ITEMS))
        self.assertEqual(self.m.ITEMS["M_STAN_Q"], ("Standard Queen Mattress", 1045))
        self.assertEqual(self.m.ITEMS["M_STAN_K"], ("Standard King Mattress", 1195))
        self.assertEqual(self.m.ITEMS["P_DOWN_S"], ("Standard Down Pillow", 119))
        self.assertEqual(self.m.ITEM_CATALOG[0][0], "M_STAN_Q")
        self.assertEqual(len(self.m.EVENT_NAMES), 23)

    def test_event_schema_and_semantics(self):
        keys = ["device", "ecommerce", "event_name", "event_previous_timestamp", "event_timestamp", "geo", "items",
                "traffic_source", "user_first_touch_timestamp", "user_id"]
        item_keys = ["coupon", "item_id", "item_name", "item_revenue_in_usd", "price_in_usd", "quantity"]
        for dataset in ("events_hist", "events_json", "events_new", "events_update", "events_all"):
            events = self.ecommerce[dataset]
            with self.subTest(dataset):
                self.assertTrue(all(list(e) == keys for e in events))
                self.assertTrue(all(e["event_name"] in self.m.EVENT_NAMES for e in events))
                self.assertTrue(all(e["traffic_source"] in self.m.TRAFFIC_SOURCES for e in events))
                self.assertTrue(all(e["device"] in self.m.DEVICES for e in events))
                self.assertTrue(all(e["event_timestamp"] > e["user_first_touch_timestamp"] for e in events))
                for e in events:
                    for item in e["items"]:
                        self.assertEqual(list(item), item_keys)
                        self.assertEqual(self.m.ITEMS[item["item_id"]], (item["item_name"], int(item["price_in_usd"])))
                        self.assertIn(item["coupon"], (None, "NEWBED10"))
                    if e["event_name"] == "finalize":
                        revenue = round(sum(i["item_revenue_in_usd"] for i in e["items"]), 2)
                        self.assertEqual(e["ecommerce"]["purchase_revenue_in_usd"], revenue)
                        self.assertEqual(e["ecommerce"]["total_item_quantity"], sum(i["quantity"] for i in e["items"]))
                        self.assertEqual(e["ecommerce"]["unique_items"], len(e["items"]))
                    else:
                        self.assertEqual(set(e["ecommerce"].values()), {None})
                        self.assertTrue(all(i["item_revenue_in_usd"] is None for i in e["items"]))
        hist = self.ecommerce["events_hist"]
        self.assertEqual({e["event_name"] for e in hist}, set(self.m.EVENT_NAMES))
        self.assertEqual({e["traffic_source"] for e in hist}, set(self.m.TRAFFIC_SOURCES))
        self.assertEqual({e["device"] for e in hist}, set(self.m.DEVICES))
        self.assertEqual({i["item_id"] for e in hist for i in e["items"]}, set(self.m.ITEMS))
        self.assertTrue(any(len(e["items"]) > 2 for e in hist))
        revenue = collections.Counter()
        for e in hist:
            if e["event_name"] == "finalize":
                revenue[e["traffic_source"]] += e["ecommerce"]["purchase_revenue_in_usd"]
        self.assertEqual(revenue.most_common(1)[0][0], "email")

    def test_previous_timestamp_chain(self):
        for dataset in ("events_hist", "events_json", "events_all"):
            with self.subTest(dataset):
                last = {}
                for e in self.ecommerce[dataset]:
                    self.assertEqual(e["event_previous_timestamp"], last.get(e["user_id"]))
                    self.assertNotIn((e["user_id"], e["event_timestamp"]), {(e["user_id"], last.get(e["user_id"]))})
                    last[e["user_id"]] = e["event_timestamp"]

    def test_users_sales_events_referential_integrity(self):
        d = self.ecommerce
        hist_users = {u["user_id"]: u for u in d["users_hist"]}
        final_users = {u["user_id"]: u for u in d["users_final"]}
        self.assertEqual(len(hist_users), 3000)
        emails = [u["email"] for u in d["users_hist"] if u["email"] is not None]
        self.assertEqual(len(emails), len(set(emails)))
        self.assertTrue(all(len(u["user_id"]) == 17 and u["user_id"].startswith("UA") for u in d["users_hist"]))
        self.assertTrue(all(e["user_id"] in hist_users for e in d["events_hist"] + d["events_json"]))
        self.assertTrue(all(e["user_id"] in final_users for e in d["events_update"] + d["kafka_events"]))
        final_emails = [u["email"] for u in d["users_final"] if u["email"] is not None]
        self.assertEqual(len(final_emails), len(set(final_emails)))
        self.assertGreater(len(final_emails), len(emails))

        sales_emails = [s["email"] for s in d["sales_all"]]
        self.assertEqual(len(sales_emails), len(set(sales_emails)))  # every purchaser buys once
        self.assertTrue(set(sales_emails) <= set(final_emails))
        self.assertTrue({s["email"] for s in d["sales_hist"]} <= set(emails))
        self.assertEqual(len(d["sales_hist"]), self.m.dataset_facts("ecommerce")["events_hist_purchases"])
        order_ids = [s["order_id"] for s in d["sales_all"]]
        self.assertEqual(len(order_ids), len(set(order_ids)))
        for s in d["sales_all"]:
            self.assertEqual(list(s), ["order_id", "email", "transaction_timestamp", "total_item_quantity",
                                       "purchase_revenue_in_usd", "unique_items", "items"])
            self.assertEqual(s["purchase_revenue_in_usd"], round(sum(i["item_revenue_in_usd"] for i in s["items"]), 2))

        events_users = {e["user_id"] for e in d["events_all"]}
        self.assertEqual(len(d["transactions"]), len(d["sales_all"]))
        for row, sale in zip(d["transactions"], d["sales_all"]):
            self.assertEqual(len(row), 6 + 12)
            self.assertIn(row[0], events_users)
            self.assertEqual(final_users[row[0]]["email"], sale["email"])
            self.assertEqual(row[1], sale["order_id"])
            quantities = {i["item_id"]: i["quantity"] for i in sale["items"]}
            self.assertEqual(dict(zip(self.m.PIVOT_ITEM_ORDER, row[6:])),
                             {i: quantities.get(i) for i in self.m.PIVOT_ITEM_ORDER})
        # abandoned carts: users with items in their events but no purchase
        carted = {e["user_id"] for e in d["events_hist"] if e["items"]}
        bought = {e["user_id"] for e in d["events_hist"] if e["event_name"] == "finalize"}
        self.assertGreater(len(carted - bought), 100)
        self.assertEqual({i["item_id"] for e in d["events_hist"] if e["user_id"] in carted - bought
                          for i in e["items"]}, set(self.m.ITEMS))

    def test_updates_support_the_delta_lake_lessons(self):
        d = self.ecommerce
        hist_keys = {(e["user_id"], e["event_timestamp"]) for e in d["events_hist"]}
        update_keys = [(e["user_id"], e["event_timestamp"]) for e in d["events_update"]]
        self.assertEqual(sum(1 for k in update_keys if k in hist_keys), 60)
        new = [e for e in d["events_update"] if (e["user_id"], e["event_timestamp"]) not in hist_keys]
        self.assertEqual(len(new), len(d["events_new"]))
        self.assertTrue(any(e["traffic_source"] == "email" for e in new))
        self.assertTrue(any(e["traffic_source"] != "email" for e in new))
        self.assertEqual(len(d["events_all"]), len(d["events_hist"]) + len(d["events_new"]))
        self.assertEqual(len({(e["user_id"], e["event_timestamp"]) for e in d["events_all"]}), len(d["events_all"]))

        hist = {u["user_id"]: u for u in d["users_hist"]}
        rows = d["users_30m"]
        self.assertTrue(all(list(r) == ["user_id", "user_first_touch_timestamp", "email"] for r in rows))
        counts = collections.Counter((r["user_id"], r["user_first_touch_timestamp"], r["email"]) for r in rows)
        self.assertTrue(any(c > 1 for c in counts.values()))  # exact duplicates (DISTINCT in DE 2.4)
        by_user = collections.defaultdict(list)
        for r in rows:
            by_user[r["user_id"]].append(r["email"])
        self.assertTrue(any(None in v and any(e is not None for e in v) for v in by_user.values()))  # max(email) trick
        existing = [r for r in rows if r["user_id"] in hist]
        fills = [r for r in existing if hist[r["user_id"]]["email"] is None and r["email"] is not None]
        self.assertEqual(len(fills), 120)
        self.assertEqual(len(existing), 160)
        self.assertTrue(all(len(v) == 1 for u, v in by_user.items() if u in hist))  # MERGE-safe: one source row per match
        deduped = {u: max([e for e in v if e is not None], default=None) for u, v in by_user.items()}
        non_null = [e for e in deduped.values() if e is not None]
        self.assertEqual(len(non_null), len(set(non_null)))  # one user per email after deduplication
        hist_emails = {u["email"] for u in d["users_hist"] if u["email"] is not None}
        self.assertFalse(hist_emails & {r["email"] for r in rows if r["user_id"] not in hist})
        self.assertTrue(any(r["email"] is None for r in rows))

    def test_kafka_dataset(self):
        d = self.ecommerce
        rows, files = d["kafka_rows"], d["kafka_files"]
        self.assertEqual(len(rows), 2252)
        self.assertEqual([len(f) for f in files], self.m.KAFKA_FILE_SIZES)
        self.assertEqual(len(files[1]), 321)
        self.assertEqual(sum(len(f) for f in files), 2252)
        stamps = sorted(r["timestamp"] for r in rows)
        self.assertEqual(stamps[:5], [1593879303631, 1593879304224, 1593879305465, 1593879305482, 1593879305746])
        self.assertEqual(stamps[-5:], [1593881092076, 1593881093394, 1593881093452, 1593881095799, 1593881096290])
        self.assertEqual([r["timestamp"] for r in rows], sorted(r["timestamp"] for r in rows))
        last_offset = {}
        for row in rows:
            self.assertEqual(row["topic"], "clickstream")
            self.assertIn(row["partition"], (0, 1))
            self.assertGreater(row["offset"], last_offset.get(row["partition"], -1))
            last_offset[row["partition"]] = row["offset"]
            payload = json.loads(row["value"])
            self.assertEqual(row["key"].decode(), payload["user_id"])
            self.assertEqual(row["timestamp"], payload["event_timestamp"] // 1000)
            self.assertEqual(sorted(payload), sorted(["device", "ecommerce", "event_name", "event_previous_timestamp",
                                                      "event_timestamp", "geo", "items", "traffic_source",
                                                      "user_first_touch_timestamp", "user_id"]))
        events = d["kafka_events"]
        self.assertTrue(any(e["event_name"] == "finalize" and all(i["coupon"] for i in e["items"]) for e in events))
        self.assertTrue(any(len(e["items"]) > 2 for e in events))
        self.assertTrue(any(e["event_name"] == "finalize" and e["traffic_source"] == "email" for e in events))
        line = self.m._kafka_json_line(rows[0])
        self.assertEqual(base64.b64decode(line["key"]), rows[0]["key"])
        self.assertEqual(base64.b64decode(line["value"]), rows[0]["value"])

    def test_healthcare(self):
        files, patients = self.m.build_healthcare()
        self.assertEqual(sorted(files), [f"{i:02d}.json" for i in range(1, 13)])
        mrns = {mrn for mrn, _ in patients}
        self.assertIn((40580129, "Nicholas Spears"), patients)
        rows = [r for rows in files.values() for r in rows]
        self.assertTrue(all(list(r) == ["device_id", "heartrate", "mrn", "time"] for r in rows))
        self.assertTrue(all(r["mrn"] in mrns and isinstance(r["time"], float) for r in rows))
        self.assertTrue(any(r["heartrate"] <= 0 for r in rows))
        self.assertGreater(sum(1 for r in rows if r["heartrate"] > 0), len(rows) * 0.95)
        days = {datetime.datetime.fromtimestamp(r["time"], tz=datetime.timezone.utc).day for r in files["03.json"]}
        self.assertEqual(days, {3})

    def test_retail_pipeline_feeds(self):
        d = self.m.build_retail_pipeline()
        self.assertEqual({k: len(v) for k, v in d.items()}, {"customers": 10, "orders": 10, "status": 10})
        inserted, seen_orders = set(), set()
        deletes = 0
        for batch in range(10):
            for row in d["customers"][batch]:
                self.assertEqual(list(row), ["customer_id", "name", "email", "address", "city", "state", "zip_code",
                                             "operation", "timestamp"])
                self.assertIn(row["operation"], ("INSERT", "UPDATE", "DELETE", None))
                self.assertGreater(row["timestamp"], 1640995200)
                if row["operation"] == "DELETE":
                    deletes += 1
                    self.assertEqual({v for k, v in row.items() if k not in ("customer_id", "operation", "timestamp")},
                                     {None})
                if row["operation"] == "INSERT":
                    inserted.add(row["customer_id"])
            for row in d["orders"][batch]:
                self.assertEqual(list(row), ["order_id", "order_timestamp", "customer_id", "notifications"])
                self.assertIn(row["customer_id"], inserted)
                self.assertGreater(row["order_timestamp"], "2021-01-01")
                self.assertIn(row["notifications"], ("Y", "N"))
                seen_orders.add(row["order_id"])
            for row in d["status"][batch]:
                self.assertEqual(list(row), ["order_id", "order_status", "status_timestamp"])
                self.assertIn(row["order_id"], seen_orders)
        statuses = [r for batch in d["status"] for r in batch]
        self.assertEqual(sum(1 for r in statuses if r["status_timestamp"] <= 1640995200), 2)
        self.assertEqual({r["order_status"] for r in statuses}, {"on the way", "delivered", "canceled", "return processed"})
        self.assertGreater(deletes, 0)
        operations = [r["operation"] for batch in d["customers"] for r in batch]
        self.assertIn(None, operations)
        self.assertIn("UPDATE", operations)
        email_pattern = r"^([a-zA-Z0-9_\-\.]+)@([a-zA-Z0-9_\-\.]+)\.([a-zA-Z]{2,5})$"
        import re
        good = [r for batch in d["customers"] for r in batch if r["operation"] in ("INSERT", "UPDATE")]
        self.assertGreater(sum(1 for r in good if not re.match(email_pattern, r["email"])), 0)
        self.assertGreater(sum(1 for r in good if re.match(email_pattern, r["email"])), 100)

    def test_retail_org_and_small_datasets(self):
        customers, orders = self.m.build_retail_org()
        names = {(c["customer_id"], c["customer_name"]) for c in customers}
        self.assertTrue(all((o["customer_id"], o["customer_name"]) in names for o in orders))
        self.assertEqual({"Los Angeles", "Chicago"} - {c["city"] for c in customers}, set())
        self.assertEqual(sum(1 for o in orders if o["order_number"] is None), 3)
        self.assertTrue(all(len(o["ordered_products"]) == int(o["number_of_line_items"]) for o in orders))
        flights = self.m.build_flights()
        self.assertTrue(all(len(r) == 5 and r[3] != r[4] and r[2] > 0 for r in flights))
        self.assertTrue(all(len(r[0]) == 8 for r in flights))
        movies = self.m.build_movies()
        self.assertEqual(len({m[0] for m in movies}), len(movies))
        taxi = self.m.build_nyctaxi()
        self.assertTrue(all(r[1] > r[0] and r[2] > 0 and r[3] > 0 for r in taxi))


class GenerateDatasetTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.m = load_module()
        self.spark = FakeSpark()
        self.m.spark = self.spark
        self.m.dbutils = FakeDbutils()
        self.DA = types.SimpleNamespace(paths=types.SimpleNamespace(datasets=str(self.root)))

    def generate_all(self):
        for name in self.m.DATASET_NAMES:
            self.assertTrue(self.m.generate_dataset(self.DA, name))

    def test_generation_is_idempotent(self):
        self.assertTrue(self.m.generate_dataset(self.DA, "flights"))
        marker = self.root / "flights" / "_SUCCESS_serverless_v1"
        self.assertTrue(marker.exists())
        before = (self.root / "flights" / "departuredelays.csv").stat().st_mtime_ns
        self.assertFalse(self.m.generate_dataset(self.DA, "flights"))
        self.assertEqual((self.root / "flights" / "departuredelays.csv").stat().st_mtime_ns, before)
        marker.unlink()  # an interrupted run (no marker) is regenerated from scratch
        (self.root / "flights" / "stale.txt").write_text("x")
        self.assertTrue(self.m.generate_dataset(self.DA, "flights"))
        self.assertFalse((self.root / "flights" / "stale.txt").exists())

    def test_spark_writes_have_valid_rows_and_expected_paths(self):
        self.generate_all()
        written = {Path(p).relative_to(self.root).as_posix(): (fmt, rows) for p, fmt, _, rows in self.spark.log}
        base = "ecommerce"
        facts = self.m.DOCUMENTED_FACTS["ecommerce"]
        expected = {
            f"{base}/delta/events_hist": ("delta", facts["events_hist"]),
            f"{base}/delta/sales_hist": ("delta", facts["sales_hist"]),
            f"{base}/delta/users_hist": ("delta", facts["users_hist"]),
            f"{base}/delta/item_lookup": ("delta", 12),
            f"{base}/delta/events_raw": ("delta", 2252),
            f"{base}/delta/events": ("delta", facts["events"]),
            f"{base}/delta/sales": ("delta", facts["sales"]),
            f"{base}/delta/users": ("delta", facts["users"]),
            f"{base}/delta/transactions": ("delta", facts["transactions"]),
            f"{base}/delta/events_update": ("delta", facts["events_update"]),
            f"{base}/delta/users_update": ("delta", facts["users_30m"]),
            f"{base}/raw/events-historical": ("parquet", facts["events_hist"]),
            f"{base}/raw/sales-historical": ("parquet", facts["sales_hist"]),
            f"{base}/raw/sales-30m": ("parquet", facts["sales_30m"]),
            f"{base}/raw/users-historical": ("parquet", facts["users_hist"]),
            f"{base}/raw/users-30m": ("parquet", facts["users_30m"]),
            f"{base}/raw/item-lookup": ("parquet", 12),
            "nyctaxi-with-zipcodes/data": ("delta", 2000),
        }
        self.assertEqual(written, expected)
        for name in self.m.DATASET_NAMES:
            self.assertTrue((self.root / name / "_SUCCESS_serverless_v1").is_file())

    def test_generated_files(self):
        self.generate_all()
        raw = self.root / "ecommerce" / "raw"

        kafka = sorted(p.name for p in (raw / "events-kafka").iterdir())
        self.assertEqual(kafka, [f"{i:03d}.json" for i in range(11)])
        lines = (raw / "events-kafka" / "001.json").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 321)
        first = json.loads(lines[0])
        self.assertEqual(sorted(first), ["key", "offset", "partition", "timestamp", "topic", "value"])
        self.assertEqual(json.loads(base64.b64decode(first["value"]))["user_id"], base64.b64decode(first["key"]).decode())
        total = sum(len((raw / "events-kafka" / n).read_text(encoding="utf-8").splitlines()) for n in kafka)
        self.assertEqual(total, 2252)

        events_json = (raw / "events-500k-json" / "part-00000.json").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(events_json), self.m.DOCUMENTED_FACTS["ecommerce"]["events_500k_json"])
        self.assertIsNone(json.loads(events_json[0])["ecommerce"]["purchase_revenue_in_usd"])

        users = list(csv.reader(io.StringIO((raw / "users-500k-csv" / "part-00000.csv").read_text(encoding="utf-8")),
                                delimiter="\t"))
        self.assertEqual(users[0], ["user_id", "user_first_touch_timestamp", "email"])
        self.assertEqual(len(users) - 1, 3000)
        self.assertTrue(all(len(r) == 3 for r in users))

        sales_files = sorted(p.name for p in (raw / "sales-csv").iterdir())
        self.assertEqual(sales_files, ["000.csv", "001.csv", "002.csv", "003.csv"])
        for name in sales_files:
            text = (raw / "sales-csv" / name).read_text(encoding="utf-8")
            rows = list(csv.reader(io.StringIO(text), delimiter="|", escapechar="\\", doublequote=False))
            self.assertEqual(rows[0][:3], ["order_id", "email", "transaction_timestamp"])
            self.assertEqual(len(rows), 101)
            for row in rows[1:]:
                self.assertEqual(len(row), 7)
                self.assertEqual(len(json.loads(row[6])), int(row[5]))

        products = sorted(p.name for p in (raw / "products-csv").iterdir())
        self.assertEqual(len(products), 4)
        self.assertEqual(products[0], "part-00000-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2367-1-c000.csv")
        first_file = (raw / "products-csv" / products[0]).read_text(encoding="utf-8").splitlines()
        self.assertEqual(first_file[:2], ["item_id,name,price", "M_STAN_Q,Standard Queen Mattress,1045.0"])
        product_rows = [r for n in products for r in list(csv.reader(io.StringIO((raw / "products-csv" / n).read_text())))[1:]]
        self.assertEqual(len(product_rows), 12)

        health = self.root / "healthcare"
        self.assertEqual(sorted(p.name for p in (health / "tracker" / "streaming").iterdir()),
                         [f"{i:02d}.json" for i in range(1, 13)])
        patients = list(csv.reader((health / "patient" / "patient_info.csv").read_text().splitlines()))
        self.assertEqual(patients[0], ["mrn", "name"])
        self.assertEqual(len(patients), 8)

        retail = self.root / "retail-pipeline"
        for topic in ("orders", "customers", "status"):
            names = sorted(p.name for p in (retail / topic / "stream_json").iterdir())
            self.assertEqual(names, [f"{i:02d}.json" for i in range(10)])
            for name in names:
                for line in (retail / topic / "stream_json" / name).read_text(encoding="utf-8").splitlines():
                    json.loads(line)

        org = self.root / "retail-org"
        header = (org / "customers" / "customers.csv").read_text(encoding="utf-8").splitlines()[0].split(",")
        self.assertEqual(header[:3], ["customer_id", "tax_id", "tax_code"])
        orders = [json.loads(line) for line in (org / "sales_orders" / "part-00000.json").read_text().splitlines()]
        self.assertEqual(len(orders), 300)

        delays = list(csv.reader((self.root / "flights" / "departuredelays.csv").read_text().splitlines()))
        self.assertEqual(delays[0], ["date", "delay", "distance", "origin", "destination"])
        self.assertTrue(all(len(r) == 5 for r in delays))
        movies = list(csv.reader((self.root / "movie_ratings" / "movies.csv").read_text().splitlines()))
        self.assertEqual(movies[0][:2], ["title", "year"])
        self.assertTrue(all(len(r) == len(movies[0]) for r in movies))


if __name__ == "__main__":
    unittest.main()
