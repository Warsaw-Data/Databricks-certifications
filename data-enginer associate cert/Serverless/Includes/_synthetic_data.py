# Databricks notebook source
# Synthetic course datasets for the serverless / Databricks Free Edition version of the course.
#
# `_serverless_common` runs this notebook with %run (same namespace; `spark`, `dbutils` and `DA` are globals at call time).
# The public API is `generate_dataset(DA, name)`; it writes `<DA.paths.datasets>/<name>/...` and is idempotent: the marker
# file `<datasets>/<name>/_SUCCESS_serverless_v1` is written last and, when present, generation is skipped.
#
# The module has two layers:
#   1. pure-Python builders (`build_*`, no Spark, deterministic: every dataset uses a fixed `random.Random(seed)`)
#   2. a thin Spark / file writer layer (`_write_*`, `_gen_*`) that persists the rows with explicit DDL schemas
# `dataset_facts(name)` returns the counts computed by layer 1; `DOCUMENTED_FACTS` (below) pins them and is checked by
# tests\test_serverless_synthetic_data.py. All timestamps are UTC.
#
# ======================================================================================================================
# DATASETS  (top-level names accepted by generate_dataset; paths relative to DA.paths.datasets)
# ======================================================================================================================
#
# "ecommerce"  (BedBricks mattress / pillow shop; used by DE 0, 2, 3 and indirectly 4-7)
#   Shared entities:
#     * 3,000 users in users_hist (user_id "UA" + 15 digits, e.g. UA000000106116176; unique emails; 226 users have a NULL email);
#       user_first_touch_timestamp in MICROseconds (2020-05-15 .. 2020-06-19)
#     * 12 items (item_lookup), ids M_STAN_T/F/Q/K, M_PREM_T/F/Q/K, P_FOAM_S/K, P_DOWN_S/K (see ITEM_CATALOG)
#     * 23 event names: main mattresses pillows premium original foam down careers faq press reviews warranty login guest
#       register email_coupon add_item cart checkout shipping_info delivery cc_info finalize
#     * 6 traffic sources: direct, email, facebook, google, instagram, youtube (email has the highest revenue);
#       6 devices: macOS, iOS, Android, Windows, Linux, ChromeOS; 40 US (city, state) pairs
#     * every purchase = one `finalize` event (only event with ecommerce.* not NULL and items with item_revenue_in_usd);
#       every purchaser buys exactly once, so `sales.email` is unique and every sales email exists in users
#     * coupon is NULL or "NEWBED10" (10% off the whole order, only on finalize events / sales items)
#   Event / sales schemas (identical to the Academy data):
#     EVENTS  device STRING, ecommerce STRUCT<purchase_revenue_in_usd DOUBLE, total_item_quantity BIGINT, unique_items BIGINT>,
#             event_name STRING, event_previous_timestamp BIGINT (NULL for a user's first event), event_timestamp BIGINT (us),
#             geo STRUCT<city STRING, state STRING>,
#             items ARRAY<STRUCT<coupon STRING, item_id STRING, item_name STRING, item_revenue_in_usd DOUBLE,
#                                price_in_usd DOUBLE, quantity BIGINT>> ([] when the event has no items),
#             traffic_source STRING, user_first_touch_timestamp BIGINT (us), user_id STRING
#     SALES   order_id BIGINT, email STRING, transaction_timestamp BIGINT (us), total_item_quantity BIGINT,
#             purchase_revenue_in_usd DOUBLE, unique_items BIGINT, items ARRAY<STRUCT<...same item struct...>>
#     USERS   user_id STRING, user_first_touch_timestamp BIGINT, email STRING            (raw/* files)
#             + updated TIMESTAMP                                                        (delta/users*)
#     KAFKA   key BINARY (= user_id), offset BIGINT, partition INT, timestamp BIGINT (ms), topic STRING ('clickstream'),
#             value BINARY (= the EVENTS payload as a JSON string with all fields, nulls written explicitly)
#   Delta tables (<datasets>/ecommerce/delta/<table>; read with delta.`...`):
#     events_hist     EVENTS      = raw/events-historical
#     sales_hist      SALES       = raw/sales-historical           (DE 0 `sales`; 1 row per distinct email)
#     users_hist      USERS+updated                                (3,000 rows; DE 0 `users`, DE 3.5 `users`)
#     item_lookup     item_id STRING, name STRING, price INT       (12 rows; DE 0 `products`)
#     events_raw      KAFKA       = raw/events-kafka               (2,252 rows)
#     events          EVENTS      = events_hist + new rows of events_update (DE 2.6L)
#     sales           SALES       = sales_hist + sales_30m         (DE 2.6L)
#     users           USERS+updated = users_hist after the DE 3.5 MERGE (DE 2.6L)
#     transactions    user_id STRING, order_id, transaction_timestamp, total_item_quantity, unique_items BIGINT,
#                     purchase_revenue_in_usd DOUBLE, then 12 BIGINT columns P_FOAM_K M_STAN_Q P_FOAM_S M_PREM_Q M_STAN_F
#                     M_STAN_T M_PREM_K M_PREM_F M_STAN_K M_PREM_T P_DOWN_S P_DOWN_K (summed quantity, NULL if not bought);
#                     one row per sale of delta/sales
#     events_update   EVENTS: new events (2020-07-01..04) + 60 rows that duplicate events_hist rows (same user_id,
#                     event_timestamp) -> the DE 3.5 MERGE skips them; only traffic_source = 'email' rows get inserted
#     users_update    USERS+updated: same rows as raw/users-30m
#   Raw files (<datasets>/ecommerce/raw/<dir>):
#     events-kafka        000.json .. 010.json, JSON lines with the KAFKA schema; time-ordered chunks (001.json has 321 rows);
#                         2,252 rows; timestamp ms: first five 1593879303631 1593879304224 1593879305465 1593879305482
#                         1593879305746, last five 1593881092076 1593881093394 1593881093452 1593881095799 1593881096290
#                         (same facts as the Academy data); includes `finalize` events and events with 3+ items
#     events-500k-json    1 JSON-lines file, EVENTS schema (explicit nulls), 2020-06-26..07-01
#     events-historical   1 parquet file, EVENTS schema (= delta/events_hist)
#     sales-historical    1 parquet file, SALES schema (= delta/sales_hist)
#     sales-30m           1 parquet file, SALES schema (new orders 2020-07-01..04; same columns/order as sales-historical)
#     sales-csv           000.csv .. 003.csv, '|' delimited, header, 100 rows each (first 400 sales); columns order_id,
#                         email, transaction_timestamp, total_item_quantity, purchase_revenue_in_usd, unique_items, items
#                         (items = JSON text, quoted, inner quotes escaped with backslash)
#     users-historical    1 parquet file: USERS (3 cols, no `updated`) = users_hist
#     users-30m           1 parquet file: USERS (3 cols): new users, exact duplicates, rows with NULL email, existing users
#                         whose NULL email is filled in (DE 3.5 MERGE), unchanged existing users (DE 2.4 / 3.5 dedupe)
#     users-500k-csv      1 TAB-separated file with header (user_id, user_first_touch_timestamp, email) = users_hist
#     item-lookup         1 parquet file: item_id STRING, name STRING, price INT (12 rows)
#     products-csv        4 CSV files with header (item_id,name,price; price like 1045.0), 3 rows each; part-00000 is named
#                         part-00000-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2367-1-c000.csv
#                         (DE 0.08L references it) and its first row is M_STAN_Q / Standard Queen Mattress / 1045.0
#   Counts (details in DOCUMENTED_FACTS["ecommerce"]; the Academy numbers - 97,150 macOS events, 204,586 pivot rows, 10,510
#   sales, 38,939 emails, 9,056 purchase events ... - do NOT apply; labs must compute them or use the values below):
#     events_hist 16,906 rows / 2,000 distinct users / 766 purchases (= finalize events = sales_hist rows) / 5,857 macOS rows
#     events (delta) 19,620 = events_hist + 2,714 new; events_update 2,774 (2,714 new + 60 duplicates of events_hist rows)
#     events-500k-json 3,896; events-kafka / events_raw 2,252 (86 finalize events, 31 events with 3+ items, 325 users)
#     sales_hist 766; sales_30m 109; sales (delta) 875; sales-csv 400; transactions 875
#     users_hist 3,000 (226 NULL emails); users-30m 710 rows (35 NULL emails; 120 existing users get an email, 40 existing
#     users are unchanged, 500 new users, 25 exact duplicates, 25 NULL-email twins of new users); users (delta) 3,500
#     all 23 event names appear in events_hist; revenue by traffic_source: email > google > facebook > direct > instagram > youtube
#
# "healthcare"
#   tracker/streaming/01.json .. 12.json   JSON lines: device_id BIGINT, heartrate DOUBLE (about 1% are 0.0 -> dropped by the
#                                           `positive_heartrate` expectation), mrn BIGINT, time DOUBLE (epoch seconds);
#                                           one file per day 2020-02-01 .. 2020-02-12, 7 patients, a reading every ~30 min
#   patient/patient_info.csv               header; mrn, name (7 patients; 40580129 Nicholas Spears, 52804177 Lynn Russell,
#                                           65300842 Samuel Hughes, ...) - every tracker mrn exists here
#
# "retail-pipeline"  (DLT / jobs lessons; DataFactory copies <topic>/stream_json/NN.json one batch at a time)
#   orders/stream_json/00.json .. 09.json     JSON lines: order_id (string), order_timestamp ("YYYY-MM-DD HH:MM:SS", all 2022),
#                                             customer_id (string), notifications ("Y" | "N")
#   customers/stream_json/00.json .. 09.json  CDC feed, JSON lines: customer_id, name, email, address, city, state, zip_code,
#                                             operation ("INSERT" | "UPDATE" | "DELETE"), timestamp (epoch seconds, ordering
#                                             key); DELETE rows have NULL in every field except customer_id/operation/timestamp;
#                                             a few bad rows (invalid email, NULL operation, NULL address) exercise expectations
#   status/stream_json/00.json .. 09.json     JSON lines: order_id (string), order_status ("on the way" | "delivered" |
#                                             "canceled" | "return processed"), status_timestamp (epoch seconds, > 1640995200
#                                             except 2 rows that the `valid_timestamp` expectation drops)
#   The three directories contain ONLY the NN.json files (the marker file lives in retail-pipeline/).
#
# "retail-org"  (DE 5.1.3 pipeline)
#   sales_orders/part-00000.json  JSON lines: customer_id, customer_name, number_of_line_items (string), order_datetime (string,
#                                 epoch seconds), order_number (3 rows NULL), ordered_products ARRAY<STRUCT<curr, id, name,
#                                 price, qty, unit>>
#   customers/customers.csv       header (customer_id, tax_id, tax_code, customer_name, state, city, postcode, street, number,
#                                 unit, region, district, lon, lat, ship_to_address, valid_from, valid_to, units_purchased,
#                                 loyalty_segment); cities include 'Los Angeles' and 'Chicago'; customer_id/customer_name
#                                 match sales_orders
#
# "movie_ratings"   movies.csv (header): title, year, genre, director, budget, rating, votes
# "flights"         departuredelays.csv (header): date (MMddHHmm string), delay, distance, origin, destination; no malformed rows
# "nyctaxi-with-zipcodes"   data/  Delta table: tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
#                           trip_distance DOUBLE, fare_amount DOUBLE, pickup_zip INT, dropoff_zip INT
#
# NOT generated (listed in the Academy index but never read by any notebook): bronze, date-lookup, gym-logs, gym-mac-logs,
# kafka-30min, pii. Academy-only derivations: DA.paths.kafka_events = ecommerce/raw/events-kafka, DA.paths.events_json =
# ecommerce/raw/events-500k-json, users_csv/products_csv/sales_csv = copies of raw/users-500k-csv, products-csv, sales-csv,
# ecommerce_db (SQLite) is built from raw/users-historical, DataFactory source_dir = retail-pipeline, healthcare DataFactory
# source = healthcare/tracker/streaming.

import base64
import calendar
import csv
import datetime
import io
import json
import math
import os
import random
import time

_MARKER = "_SUCCESS_serverless_v1"
_SEED = 20240601
_US = 1_000_000

# COMMAND ----------

# --- constants -----------------------------------------------------------------------------------------------------------

# item_id -> (name, price); the order is the row order of item_lookup / products-csv (part-00000 starts with M_STAN_Q)
ITEM_CATALOG = [
    ("M_STAN_Q", "Standard Queen Mattress", 1045),
    ("M_PREM_Q", "Premium Queen Mattress", 1795),
    ("M_STAN_K", "Standard King Mattress", 1195),
    ("M_PREM_K", "Premium King Mattress", 1995),
    ("M_STAN_F", "Standard Full Mattress", 945),
    ("M_PREM_F", "Premium Full Mattress", 1495),
    ("M_STAN_T", "Standard Twin Mattress", 595),
    ("M_PREM_T", "Premium Twin Mattress", 1095),
    ("P_FOAM_S", "Standard Foam Pillow", 59),
    ("P_FOAM_K", "King Foam Pillow", 69),
    ("P_DOWN_S", "Standard Down Pillow", 119),
    ("P_DOWN_K", "King Down Pillow", 129),
]
ITEMS = {item_id: (name, price) for item_id, name, price in ITEM_CATALOG}
PIVOT_ITEM_ORDER = ["P_FOAM_K", "M_STAN_Q", "P_FOAM_S", "M_PREM_Q", "M_STAN_F", "M_STAN_T",
                    "M_PREM_K", "M_PREM_F", "M_STAN_K", "M_PREM_T", "P_DOWN_S", "P_DOWN_K"]
EVENT_NAMES = ["main", "mattresses", "pillows", "premium", "original", "foam", "down", "careers", "faq", "press", "reviews",
               "warranty", "login", "guest", "register", "email_coupon", "add_item", "cart", "checkout", "shipping_info",
               "delivery", "cc_info", "finalize"]
TRAFFIC_SOURCES = ["direct", "email", "facebook", "google", "instagram", "youtube"]
DEVICES = ["macOS", "iOS", "Android", "Windows", "Linux", "ChromeOS"]
COUPON = "NEWBED10"

_TRAFFIC_WEIGHTS = [("email", 34), ("google", 22), ("facebook", 12), ("instagram", 8), ("direct", 7), ("youtube", 5)]
_DEVICE_WEIGHTS = [("macOS", 34), ("iOS", 20), ("Android", 14), ("Windows", 15), ("Linux", 11), ("ChromeOS", 6)]
_MATTRESS_WEIGHTS = [("M_STAN_Q", 22), ("M_STAN_K", 15), ("M_STAN_F", 10), ("M_STAN_T", 6),
                     ("M_PREM_Q", 14), ("M_PREM_K", 11), ("M_PREM_F", 7), ("M_PREM_T", 4)]
_PILLOW_WEIGHTS = [("P_FOAM_S", 5), ("P_FOAM_K", 4), ("P_DOWN_S", 6), ("P_DOWN_K", 4)]
_INFO_PAGES = ["careers", "faq", "press", "reviews", "warranty", "login"]

_CITIES = [("Houston", "TX"), ("Huntington Park", "CA"), ("Los Angeles", "CA"), ("San Diego", "CA"), ("San Jose", "CA"),
           ("Chicago", "IL"), ("Springfield", "IL"), ("New York", "NY"), ("Brooklyn", "NY"), ("Buffalo", "NY"),
           ("Dallas", "TX"), ("Austin", "TX"), ("San Antonio", "TX"), ("Miami", "FL"), ("Orlando", "FL"), ("Tampa", "FL"),
           ("Seattle", "WA"), ("Spokane", "WA"), ("Denver", "CO"), ("Boulder", "CO"), ("Phoenix", "AZ"), ("Tucson", "AZ"),
           ("Atlanta", "GA"), ("Savannah", "GA"), ("Boston", "MA"), ("Worcester", "MA"), ("Portland", "OR"),
           ("Eugene", "OR"), ("Detroit", "MI"), ("Ann Arbor", "MI"), ("Columbus", "OH"), ("Cleveland", "OH"),
           ("Philadelphia", "PA"), ("Pittsburgh", "PA"), ("Minneapolis", "MN"), ("Las Vegas", "NV"), ("Nashville", "TN"),
           ("Charlotte", "NC"), ("Raleigh", "NC"), ("Kansas City", "MO")]
_STATE_WEIGHT = {"CA": 6, "TX": 5, "NY": 4, "FL": 3}
_CITY_WEIGHTS = [((c, s), _STATE_WEIGHT.get(s, 2)) for c, s in _CITIES]

_FIRST_NAMES = ["anna", "james", "maria", "robert", "linda", "michael", "susan", "david", "karen", "daniel", "nancy", "paul",
                "laura", "mark", "emily", "steven", "olivia", "brian", "sophia", "kevin", "grace", "jason", "amy", "eric",
                "rachel", "scott", "julia", "adam", "diana", "peter", "claire", "frank", "helen", "victor", "irene", "oscar",
                "paula", "ryan", "tina", "walter", "alice", "bruce", "carla", "derek", "elena", "felix", "gina", "hugo",
                "ivy", "jack"]
_LAST_NAMES = ["gray", "smith", "johnson", "williams", "brown", "jones", "garcia", "miller", "davis", "rodriguez", "martinez",
               "hernandez", "lopez", "gonzalez", "wilson", "anderson", "thomas", "taylor", "moore", "jackson", "martin", "lee",
               "perez", "thompson", "white", "harris", "sanchez", "clark", "ramirez", "lewis", "robinson", "walker", "young",
               "allen", "king", "wright", "scott", "torres", "nguyen", "hill", "flores", "green", "adams", "nelson", "baker",
               "hall", "rivera", "campbell", "mitchell", "carter", "kaufman", "reyes"]
_EMAIL_DOMAINS = [("gmail.com", 30), ("yahoo.com", 8), ("hotmail.com", 6), ("outlook.com", 5), ("aol.com", 3),
                  ("icloud.com", 3), ("<surname>.com", 35), ("<surname>.net", 6), ("<surname>.org", 4)]

# data windows (UTC, microseconds)
def _utc_us(year, month, day, hour=0, minute=0, second=0):
    return calendar.timegm((year, month, day, hour, minute, second, 0, 0, 0)) * _US


_HIST_FIRST_TOUCH = (_utc_us(2020, 5, 15), _utc_us(2020, 6, 19))
_NEW_FIRST_TOUCH = (_utc_us(2020, 6, 19), _utc_us(2020, 7, 3))
_HIST_WINDOW = (_utc_us(2020, 6, 19, 3), _utc_us(2020, 6, 26))
_JSON_WINDOW = (_utc_us(2020, 6, 26), _utc_us(2020, 7, 1))
_UPDATE_WINDOW = (_utc_us(2020, 7, 1), _utc_us(2020, 7, 4))
_UPDATED_TS = datetime.datetime(2020, 7, 3, 12, 0, 0, tzinfo=datetime.timezone.utc)

KAFKA_ROWS = 2252
KAFKA_FILE_SIZES = [190, 321, 210, 200, 205, 215, 195, 220, 200, 180, 116]  # 000.json .. 010.json (001.json = 321 rows)
KAFKA_FIRST_MS = [1593879303631, 1593879304224, 1593879305465, 1593879305482, 1593879305746]
KAFKA_LAST_MS = [1593881092076, 1593881093394, 1593881093452, 1593881095799, 1593881096290]
KAFKA_TOPIC = "clickstream"

# DDL schemas used by the writer layer (column order == tuple order produced by the *_to_row helpers)
_ITEM_DDL = ("ARRAY<STRUCT<coupon: STRING, item_id: STRING, item_name: STRING, item_revenue_in_usd: DOUBLE, "
             "price_in_usd: DOUBLE, quantity: BIGINT>>")
EVENTS_DDL = ("device STRING, ecommerce STRUCT<purchase_revenue_in_usd: DOUBLE, total_item_quantity: BIGINT, "
              "unique_items: BIGINT>, event_name STRING, event_previous_timestamp BIGINT, event_timestamp BIGINT, "
              "geo STRUCT<city: STRING, state: STRING>, items " + _ITEM_DDL + ", traffic_source STRING, "
              "user_first_touch_timestamp BIGINT, user_id STRING")
SALES_DDL = ("order_id BIGINT, email STRING, transaction_timestamp BIGINT, total_item_quantity BIGINT, "
             "purchase_revenue_in_usd DOUBLE, unique_items BIGINT, items " + _ITEM_DDL)
USERS_DDL = "user_id STRING, user_first_touch_timestamp BIGINT, email STRING"
USERS_UPDATED_DDL = USERS_DDL + ", updated TIMESTAMP"
ITEM_LOOKUP_DDL = "item_id STRING, name STRING, price INT"
KAFKA_DDL = "`key` BINARY, `offset` BIGINT, `partition` INT, `timestamp` BIGINT, `topic` STRING, `value` BINARY"
TRANSACTIONS_DDL = ("user_id STRING, order_id BIGINT, transaction_timestamp BIGINT, total_item_quantity BIGINT, "
                    "purchase_revenue_in_usd DOUBLE, unique_items BIGINT, "
                    + ", ".join(f"{item_id} BIGINT" for item_id in PIVOT_ITEM_ORDER))
NYCTAXI_DDL = ("tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, trip_distance DOUBLE, "
               "fare_amount DOUBLE, pickup_zip INT, dropoff_zip INT")

# COMMAND ----------

# --- pure-Python helpers -------------------------------------------------------------------------------------------------

def _weighted(rng, pairs):
    total = sum(weight for _, weight in pairs)
    x = rng.random() * total
    for value, weight in pairs:
        x -= weight
        if x < 0:
            return value
    return pairs[-1][0]


def _pick_unique(rng, seq, k):
    """k distinct elements of seq, in random order (deterministic for a seeded rng)."""
    keyed = sorted(((rng.random(), i) for i in range(len(seq))))
    return [seq[i] for _, i in keyed[:k]]


def _jsonl(rows):
    return "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)


def _to_datetime(us):
    return datetime.datetime.fromtimestamp(us // _US, tz=datetime.timezone.utc)


def _make_email(rng, taken):
    first, last = rng.choice(_FIRST_NAMES), rng.choice(_LAST_NAMES)
    while True:
        local = _weighted(rng, [(first + last, 5), (first + "." + last, 2), (first + last + str(rng.randrange(1, 99)), 3),
                                (first[0] + last, 2)])
        domain = _weighted(rng, _EMAIL_DOMAINS).replace("<surname>", rng.choice(_LAST_NAMES))
        email = f"{local}@{domain}"
        if email not in taken:
            taken.add(email)
            return email


def build_users(rng, n, first_touch_range, taken_ids, taken_emails, null_email_rate):
    """n new user profiles (dicts); user_id / email are unique against taken_ids / taken_emails (which are updated)."""
    users = []
    while len(users) < n:
        user_id = "UA%015d" % rng.randrange(100_000_000, 110_000_000)
        if user_id in taken_ids:
            continue
        taken_ids.add(user_id)
        city, state = _weighted(rng, _CITY_WEIGHTS)
        users.append({
            "user_id": user_id,
            "user_first_touch_timestamp": rng.randrange(*first_touch_range),
            "email": None if rng.random() < null_email_rate else _make_email(rng, taken_emails),
            "device": _weighted(rng, _DEVICE_WEIGHTS),
            "city": city,
            "state": state,
            "traffic_source": _weighted(rng, _TRAFFIC_WEIGHTS),
        })
    users.sort(key=lambda u: u["user_first_touch_timestamp"])
    return users


def _item(item_id, quantity, coupon=None, priced=False):
    name, price = ITEMS[item_id]
    revenue = round(price * quantity * (0.9 if coupon else 1.0), 2) if priced else None
    return {"coupon": coupon, "item_id": item_id, "item_name": name, "item_revenue_in_usd": revenue,
            "price_in_usd": float(price), "quantity": quantity}


def _make_cart(rng):
    """1-3 distinct (item_id, quantity) lines."""
    lines, used = [], set()
    for position in range(_weighted(rng, [(1, 60), (2, 30), (3, 10)])):
        mattress_share = 0.85 if position == 0 else 0.3
        pool = _MATTRESS_WEIGHTS if rng.random() < mattress_share else _PILLOW_WEIGHTS
        item_id = _weighted(rng, pool)
        if item_id in used:
            continue
        used.add(item_id)
        lines.append((item_id, _weighted(rng, [(1, 85), (2, 12), (3, 3)])))
    return lines


def _plan_session(rng, user, purchase):
    """The ordered (event_name, payload) steps of one visit; payload is a list of cart lines or None."""
    plan = [("main", None)]
    for _ in range(_weighted(rng, [(0, 30), (1, 40), (2, 30)])):
        plan.append((rng.choice(_INFO_PAGES), None))
    if purchase or rng.random() < 0.42:
        category = _weighted(rng, [("mattresses", 70), ("pillows", 30)])
        plan.append((category, None))
        plan.append((rng.choice(["premium", "original"] if category == "mattresses" else ["foam", "down"]), None))
        cart = _make_cart(rng)
        for line in cart:
            plan.append(("add_item", [line]))
        if user["traffic_source"] == "email" and rng.random() < 0.3:
            plan.append(("email_coupon", None))
        plan.append(("cart", cart))
        steps = [(rng.choice(["login", "guest", "register"]), None), ("checkout", cart), ("shipping_info", None),
                 ("delivery", None), ("cc_info", None)]
        if purchase:
            steps.append(("finalize", cart))
        else:
            steps = steps[:rng.randrange(0, 5)]
        plan.extend(steps)
    return plan


def _materialize(rng, user, plan, start_us):
    events, t = [], start_us
    for position, (name, payload) in enumerate(plan):
        if position:
            t += rng.randrange(4, 150) * _US + rng.randrange(0, _US)
        ecommerce = {"purchase_revenue_in_usd": None, "total_item_quantity": None, "unique_items": None}
        items = []
        if name in ("add_item", "cart", "checkout"):
            items = [_item(item_id, qty) for item_id, qty in payload]
        elif name == "finalize":
            coupon = COUPON if rng.random() < (0.45 if user["traffic_source"] == "email" else 0.12) else None
            items = [_item(item_id, qty, coupon, priced=True) for item_id, qty in payload]
            ecommerce = {"purchase_revenue_in_usd": round(sum(i["item_revenue_in_usd"] for i in items), 2),
                         "total_item_quantity": sum(i["quantity"] for i in items), "unique_items": len(items)}
        events.append({
            "device": user["device"],
            "ecommerce": ecommerce,
            "event_name": name,
            "event_previous_timestamp": None,
            "event_timestamp": t,
            "geo": {"city": user["city"], "state": user["state"]},
            "items": items,
            "traffic_source": user["traffic_source"],
            "user_first_touch_timestamp": user["user_first_touch_timestamp"],
            "user_id": user["user_id"],
        })
    return events


def _link_previous(events):
    """Sorts events by time and sets event_previous_timestamp to the previous event of the same user (None for the first)."""
    events.sort(key=lambda e: (e["event_timestamp"], e["user_id"]))
    last = {}
    for event in events:
        event["event_previous_timestamp"] = last.get(event["user_id"])
        last[event["user_id"]] = event["event_timestamp"]
    return events


def _session_start(rng, user, window):
    lo = max(window[0], user["user_first_touch_timestamp"] + _US)
    hi = max(lo + 1, window[1] - 30 * 60 * _US)
    return rng.randrange(lo, hi)


def build_events(rng, shoppers, window):
    """shoppers: list of (user_profile, purchase_flag). Returns time-ordered event dicts (the EVENTS schema)."""
    events = []
    for user, purchase in shoppers:
        events += _materialize(rng, user, _plan_session(rng, user, purchase), _session_start(rng, user, window))
        if not purchase and rng.random() < 0.25:
            events += _materialize(rng, user, _plan_session(rng, user, False), _session_start(rng, user, window))
    return _link_previous(events)


def _shoppers(rng, pool, n, purchase_rate):
    """n random users of the pool with a purchase flag (only users with an email can purchase)."""
    return [(u, u["email"] is not None and rng.random() < purchase_rate) for u in _pick_unique(rng, pool, n)]


def build_sales(events, first_order_id, email_by_user):
    """One sale per finalize event. Returns (sales rows sorted by time, parallel list of user_ids)."""
    rows = []
    rng = random.Random(_SEED + len(events))
    for event in events:
        if event["event_name"] != "finalize":
            continue
        rows.append((event["event_timestamp"] + rng.randrange(500_000, 3_000_000), event["user_id"], event))
    rows.sort(key=lambda r: (r[0], r[1]))
    sales, user_ids = [], []
    for offset, (ts, user_id, event) in enumerate(rows):
        sales.append({
            "order_id": first_order_id + offset,
            "email": email_by_user[user_id],
            "transaction_timestamp": ts,
            "total_item_quantity": event["ecommerce"]["total_item_quantity"],
            "purchase_revenue_in_usd": event["ecommerce"]["purchase_revenue_in_usd"],
            "unique_items": event["ecommerce"]["unique_items"],
            "items": [dict(i) for i in event["items"]],
        })
        user_ids.append(user_id)
    return sales, user_ids


def build_transactions(sales, user_ids):
    rows = []
    for sale, user_id in zip(sales, user_ids):
        qty = {i["item_id"]: i["quantity"] for i in sale["items"]}
        rows.append((user_id, sale["order_id"], sale["transaction_timestamp"], sale["total_item_quantity"],
                     sale["purchase_revenue_in_usd"], sale["unique_items"], *[qty.get(i) for i in PIVOT_ITEM_ORDER]))
    return rows


def build_kafka(rng, pool):
    """Exactly KAFKA_ROWS clickstream events with the documented first/last Kafka timestamps, split in KAFKA_FILE_SIZES files."""
    events, candidates, cursor = [], _pick_unique(rng, pool, len(pool)), 0
    window = (KAFKA_FIRST_MS[0] * 1000, KAFKA_LAST_MS[-1] * 1000)
    while len(events) < KAFKA_ROWS:
        user = candidates[cursor]
        cursor += 1
        purchase = user["email"] is not None and rng.random() < 0.3
        start = window[0] + rng.randrange(0, 1500 * _US)  # every user's first touch is before the Kafka window
        events += _materialize(rng, user, _plan_session(rng, user, purchase), start)
    events.sort(key=lambda e: (e["event_timestamp"], e["user_id"]))
    events = events[:KAFKA_ROWS]
    middle = sorted(rng.randrange(KAFKA_FIRST_MS[-1], KAFKA_LAST_MS[0] + 1) for _ in range(KAFKA_ROWS - 10))
    stamps, sub, previous_ms = KAFKA_FIRST_MS + middle + KAFKA_LAST_MS, 0, None
    for event, ms in zip(events, stamps):
        sub = min(999, sub + 7) if ms == previous_ms else rng.randrange(0, 400)
        previous_ms = ms
        event["event_timestamp"] = ms * 1000 + sub
    events = _link_previous(events)
    offsets = {0: 219_255_030, 1: 219_255_000}
    rows = []
    for event in events:
        partition = int(event["user_id"][2:]) % 2
        rows.append({
            "key": event["user_id"].encode("utf-8"),
            "offset": offsets[partition],
            "partition": partition,
            "timestamp": event["event_timestamp"] // 1000,
            "topic": KAFKA_TOPIC,
            "value": json.dumps(event, separators=(",", ":")).encode("utf-8"),
        })
        offsets[partition] += 1
    files, start = [], 0
    for size in KAFKA_FILE_SIZES:
        files.append(rows[start:start + size])
        start += size
    return events, rows, files


def _kafka_json_line(row):
    return {"key": base64.b64encode(row["key"]).decode("ascii"), "offset": row["offset"], "partition": row["partition"],
            "timestamp": row["timestamp"], "topic": row["topic"], "value": base64.b64encode(row["value"]).decode("ascii")}


_ECOMMERCE_CACHE = {}


def build_ecommerce():
    """Builds every ecommerce dataset in memory (cached). Returns a dict of lists of dicts / tuples."""
    if _ECOMMERCE_CACHE:
        return _ECOMMERCE_CACHE
    ids, emails = set(), set()

    users_hist = build_users(random.Random(_SEED + 1), 3000, _HIST_FIRST_TOUCH, ids, emails, 0.08)

    # users-30m: new users, duplicates, null emails, emails filled for existing users, unchanged existing users
    rng = random.Random(_SEED + 2)
    new_users = build_users(rng, 500, _NEW_FIRST_TOUCH, ids, emails, 0.03)
    no_email = [u for u in users_hist if u["email"] is None]
    with_email = [u for u in users_hist if u["email"] is not None]
    filled = {u["user_id"]: _make_email(rng, emails) for u in _pick_unique(rng, no_email, 120)}
    unchanged = _pick_unique(rng, with_email, 40)
    new_with_email = [u for u in new_users if u["email"] is not None]
    picked = _pick_unique(rng, new_with_email, 50)
    duplicated, null_twin = picked[:25], picked[25:]

    def raw_user(u, email):
        return {"user_id": u["user_id"], "user_first_touch_timestamp": u["user_first_touch_timestamp"], "email": email}

    users_30m = [raw_user(u, u["email"]) for u in new_users]
    users_30m += [raw_user(u, u["email"]) for u in duplicated]
    users_30m += [raw_user(u, None) for u in null_twin]
    users_30m += [raw_user(u, filled[u["user_id"]]) for u in no_email if u["user_id"] in filled]
    users_30m += [raw_user(u, u["email"]) for u in unchanged]
    users_30m = [users_30m[i] for _, i in sorted((rng.random(), i) for i in range(len(users_30m)))]

    # users after the DE 3.5 MERGE (NULL emails filled, new users inserted once)
    users_final = []
    for u in users_hist:
        email = u["email"] if u["email"] is not None else filled.get(u["user_id"])
        users_final.append(dict(u, email=email, updated=_to_datetime(u["user_first_touch_timestamp"]) if u["user_id"] not in filled
                                else _UPDATED_TS))
    users_final += [dict(u, updated=_UPDATED_TS) for u in new_users]
    email_by_user = {u["user_id"]: u["email"] for u in users_final}
    users_hist_rows = [dict(u, updated=_to_datetime(u["user_first_touch_timestamp"])) for u in users_hist]

    # events / sales
    events_hist = build_events(random.Random(_SEED + 3), _shoppers(random.Random(_SEED + 4), users_hist, 2000, 0.40),
                               _HIST_WINDOW)
    hist_buyers = {e["user_id"] for e in events_hist if e["event_name"] == "finalize"}
    events_json = build_events(random.Random(_SEED + 5), _shoppers(random.Random(_SEED + 6), users_hist, 450, 0.40), _JSON_WINDOW)

    rng = random.Random(_SEED + 7)
    update_pool = _pick_unique(rng, users_final[:3000], 250) + _pick_unique(rng, users_final[3000:], 100)
    update_shoppers = [(u, u["email"] is not None and u["user_id"] not in hist_buyers and rng.random() < 0.35)
                       for u in update_pool]
    events_new = build_events(random.Random(_SEED + 8), update_shoppers, _UPDATE_WINDOW)
    overlap = [dict(e) for e in _pick_unique(rng, events_hist, 60)]
    events_update = _link_previous_keep(events_new + overlap)
    events_all = _link_previous([dict(e) for e in events_hist + events_new])

    sales_hist, hist_sale_users = build_sales(events_hist, 1_000_001, email_by_user)
    sales_30m, new_sale_users = build_sales(events_new, 1_000_001 + len(sales_hist), email_by_user)
    sales_all = sales_hist + sales_30m
    transactions = build_transactions(sales_all, hist_sale_users + new_sale_users)

    kafka_events, kafka_rows, kafka_files = build_kafka(random.Random(_SEED + 9), users_final)

    sales_csv_rows = sales_hist[:400]
    _ECOMMERCE_CACHE.update({
        "users_hist": users_hist_rows, "users_30m": users_30m, "users_final": users_final,
        "events_hist": events_hist, "events_json": events_json, "events_new": events_new, "events_update": events_update,
        "events_all": events_all, "sales_hist": sales_hist, "sales_30m": sales_30m, "sales_all": sales_all,
        "transactions": transactions, "kafka_events": kafka_events, "kafka_rows": kafka_rows, "kafka_files": kafka_files,
        "sales_csv": sales_csv_rows, "email_by_user": email_by_user,
    })
    return _ECOMMERCE_CACHE


def _link_previous_keep(events):
    """Time-orders events WITHOUT touching event_previous_timestamp (duplicated hist rows keep their original values)."""
    return sorted(events, key=lambda e: (e["event_timestamp"], e["user_id"]))

# COMMAND ----------

# --- pure-Python builders: other datasets ----------------------------------------------------------------------------------

_PATIENTS = [(40580129, "Nicholas Spears", 23, 55.0), (52804177, "Lynn Russell", 17, 94.0),
             (65300842, "Samuel Hughes", 37, 55.5), (23918470, "Maria Sanchez", 11, 72.0),
             (31740256, "Derek Patel", 29, 66.0), (48163905, "Alice Whitman", 41, 80.0),
             (59027316, "Tom Connor", 5, 62.0)]
HEALTHCARE_DAYS = 12


def build_healthcare():
    rng = random.Random(_SEED + 20)
    files = {}
    for day in range(1, HEALTHCARE_DAYS + 1):
        start = calendar.timegm((2020, 2, day, 0, 0, 0, 0, 0, 0))
        rows = []
        for slot in range(48):
            for mrn, _, device_id, base in _PATIENTS:
                rate = 0.0 if rng.random() < 0.012 else round(base + rng.gauss(0, 2.5), 10)
                rows.append({"device_id": device_id, "heartrate": float(rate), "mrn": mrn,
                             "time": float(start + slot * 1800 + rng.randrange(0, 120))})
        files[f"{day:02d}.json"] = rows
    patients = [(mrn, name) for mrn, name, _, _ in _PATIENTS]
    return files, patients


def build_movies():
    rng = random.Random(_SEED + 21)
    adjectives = ["Silent", "Last", "Hidden", "Golden", "Broken", "Midnight", "Crimson", "Distant", "Final", "Lonely"]
    nouns = ["Harbor", "Empire", "Garden", "Signal", "River", "Kingdom", "Machine", "Letter", "Horizon", "Promise"]
    genres = ["Drama", "Comedy", "Thriller", "Action", "Sci-Fi", "Romance", "Documentary", "Animation"]
    rows, used = [], set()
    while len(rows) < 60:
        title = f"The {rng.choice(adjectives)} {rng.choice(nouns)}"
        if title in used:
            continue
        used.add(title)
        director = f"{rng.choice(_FIRST_NAMES).title()} {rng.choice(_LAST_NAMES).title()}"
        rows.append((title, rng.randrange(1990, 2020), rng.choice(genres), director,
                     rng.randrange(1, 200) * 1_000_000, round(rng.uniform(4.0, 9.2), 1), rng.randrange(1_000, 900_000)))
    return rows


_AIRPORTS = {"ATL": (33.64, -84.43), "ORD": (41.98, -87.90), "DFW": (32.90, -97.04), "DEN": (39.86, -104.67),
             "LAX": (33.94, -118.41), "SFO": (37.62, -122.38), "SEA": (47.45, -122.31), "JFK": (40.64, -73.78),
             "BOS": (42.36, -71.01), "MIA": (25.79, -80.29), "PHX": (33.43, -112.01), "LAS": (36.08, -115.15),
             "MSP": (44.88, -93.22), "DTW": (42.21, -83.35), "IAH": (29.98, -95.34), "SLC": (40.79, -111.98),
             "PDX": (45.59, -122.60), "SAN": (32.73, -117.19), "BWI": (39.18, -76.67), "ABE": (40.65, -75.44)}


def _distance_miles(a, b):
    (lat1, lon1), (lat2, lon2) = (math.radians(x) for x in _AIRPORTS[a]), (math.radians(x) for x in _AIRPORTS[b])
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return int(round(3959 * 2 * math.asin(math.sqrt(h))))


def build_flights(n=3000):
    rng = random.Random(_SEED + 22)
    codes = sorted(_AIRPORTS)
    rows = []
    while len(rows) < n:
        origin, destination = rng.choice(codes), rng.choice(codes)
        if origin == destination:
            continue
        date = "%02d%02d%02d%02d" % (rng.randrange(1, 4), rng.randrange(1, 29), rng.randrange(5, 23), rng.randrange(0, 60))
        delay = int(max(-30, min(300, round(rng.gauss(6, 28)))))
        rows.append((date, delay, _distance_miles(origin, destination), origin, destination))
    return rows


_NYC_ZIPS = [10001, 10002, 10003, 10009, 10010, 10011, 10012, 10013, 10016, 10017, 10018, 10019, 10021, 10022, 10023,
             10024, 10025, 10028, 10029, 10036, 10038, 10065, 10128, 10280, 11201, 11101]


def build_nyctaxi(n=2000):
    rng = random.Random(_SEED + 23)
    start = calendar.timegm((2016, 1, 1, 0, 0, 0, 0, 0, 0))
    rows = []
    for _ in range(n):
        pickup = start + rng.randrange(0, 31 * 86400)
        distance = round(rng.expovariate(1 / 2.6) + 0.2, 2)
        minutes = max(2, int(distance * rng.uniform(3.5, 6.5)))
        fare = round(2.5 + 2.5 * distance + 0.5 * minutes * rng.random() + rng.uniform(0, 3), 2)
        rows.append((datetime.datetime.fromtimestamp(pickup, tz=datetime.timezone.utc),
                     datetime.datetime.fromtimestamp(pickup + minutes * 60, tz=datetime.timezone.utc),
                     distance, fare, rng.choice(_NYC_ZIPS), rng.choice(_NYC_ZIPS)))
    rows.sort(key=lambda r: r[0])
    return rows


_RETAIL_PRODUCTS = [("AVpfPaoqilAPnD_xQH3d", "Sony Notebook Z", 1210.0), ("AVpgMuGwilAPnD_xfrb6", "Apple Iphone 5S", 585.0),
                    ("AVpgfDUyilAPnD_xQVL5", "Samsung Galaxy Tab", 328.5), ("AVpgDsJYLJeJML43xCUk", "LG 55 Inch TV", 799.0),
                    ("AVpfRTh1ilAPnD_xYic2", "Bose Headphones", 249.0), ("AVpfuXNwLJeJML43DqcN", "Dell Monitor", 189.0),
                    ("AVpgIUQUilAPnD_xTVRR", "Canon Camera", 439.0), ("AVpfJTA0ilAPnD_xVdiA", "HP Printer", 119.0),
                    ("AVpfH6DqLJeJML43qNOd", "Logitech Mouse", 24.0), ("AVpftwqnLJeJML43D8UP", "Kindle Reader", 99.0)]
_RETAIL_CITIES = [("Los Angeles", "CA", 34.05, -118.24), ("Chicago", "IL", 41.88, -87.63), ("Houston", "TX", 29.76, -95.37),
                  ("Phoenix", "AZ", 33.45, -112.07), ("Seattle", "WA", 47.61, -122.33), ("Boston", "MA", 42.36, -71.06),
                  ("Denver", "CO", 39.74, -104.99), ("Atlanta", "GA", 33.75, -84.39)]


def build_retail_org():
    rng = random.Random(_SEED + 24)
    customers = []
    for number in range(100):
        name = f"{rng.choice(_FIRST_NAMES).title()} {rng.choice(_LAST_NAMES).title()}"
        city, state, lat, lon = _weighted(rng, [(c, 3 if c[0] in ("Los Angeles", "Chicago") else 1) for c in _RETAIL_CITIES])
        customers.append({"customer_id": 11000 + number, "tax_id": str(rng.randrange(10**8, 10**9)), "tax_code": "",
                          "customer_name": name, "state": state, "city": city, "postcode": str(rng.randrange(10000, 99999)),
                          "street": f"{rng.choice(_LAST_NAMES).title()} St", "number": str(rng.randrange(1, 999)), "unit": "",
                          "region": "", "district": "", "lon": round(lon + rng.uniform(-0.2, 0.2), 6),
                          "lat": round(lat + rng.uniform(-0.2, 0.2), 6), "ship_to_address": f"{city}, {state}",
                          "valid_from": 1_500_000_000 + number, "valid_to": "", "units_purchased": rng.randrange(0, 40),
                          "loyalty_segment": rng.randrange(0, 4)})
    orders, base = [], calendar.timegm((2019, 8, 1, 0, 0, 0, 0, 0, 0))
    for number in range(300):
        customer = rng.choice(customers)
        lines = []
        for pid, pname, price in _pick_unique(rng, _RETAIL_PRODUCTS, _weighted(rng, [(1, 40), (2, 35), (3, 25)])):
            lines.append({"curr": "USD", "id": pid, "name": pname, "price": price, "qty": rng.randrange(1, 4), "unit": "pcs"})
        orders.append({"customer_id": customer["customer_id"], "customer_name": customer["customer_name"],
                       "number_of_line_items": str(len(lines)), "order_datetime": str(base + rng.randrange(0, 90 * 86400)),
                       "order_number": 100000 + number if number % 100 != 99 else None, "ordered_products": lines})
    return customers, orders


RETAIL_BATCHES = 10
_ORDER_STATUS_FINAL = [("delivered", 85), ("canceled", 5), ("return processed", 10)]


def build_retail_pipeline(batches=RETAIL_BATCHES):
    rng = random.Random(_SEED + 25)
    base = calendar.timegm((2022, 1, 3, 0, 0, 0, 0, 0, 0))
    streets = ["Maple", "Oak", "Cedar", "Pine", "Elm", "Lake", "Hill", "Park"]
    active, deleted, taken = {}, set(), set()
    next_customer, next_order = 10001, 50001
    out = {"customers": [], "orders": [], "status": []}
    previous_orders = []

    def customer_row(customer_id, operation, ts, fields=None):
        row = {"customer_id": customer_id, "name": None, "email": None, "address": None, "city": None, "state": None,
               "zip_code": None, "operation": operation, "timestamp": ts}
        row.update(fields or {})
        return row

    def new_fields():
        first, last = rng.choice(_FIRST_NAMES), rng.choice(_LAST_NAMES)
        city, state = rng.choice(_CITIES)
        email = _make_email(rng, taken)
        return {"name": f"{first.title()} {last.title()}", "email": email,
                "address": f"{rng.randrange(1, 9999)} {rng.choice(streets)} St", "city": city, "state": state,
                "zip_code": str(rng.randrange(10000, 99999))}

    for b in range(batches):
        day = base + b * 86400
        customers = []
        for _ in range(40 if b == 0 else rng.randrange(6, 11)):
            cid = str(next_customer)
            next_customer += 1
            fields = new_fields()
            active[cid] = fields
            customers.append(customer_row(cid, "INSERT", day + rng.randrange(0, 43200), fields))
        if b >= 1:
            for cid in _pick_unique(rng, sorted(active), 4):
                fields = dict(active[cid])
                if rng.random() < 0.5:
                    fields["email"] = _make_email(rng, taken)
                else:
                    fields["address"] = f"{rng.randrange(1, 9999)} {rng.choice(streets)} St"
                active[cid] = fields
                customers.append(customer_row(cid, "UPDATE", day + 43200 + rng.randrange(0, 40000), fields))
        if b >= 2:
            for cid in _pick_unique(rng, sorted(active), rng.randrange(1, 3)):
                del active[cid]
                deleted.add(cid)
                customers.append(customer_row(cid, "DELETE", day + 83000 + rng.randrange(0, 3000)))
        # bad rows exercising the expectations (their ids never reach the silver table)
        if b in (1, 4):
            cid = str(next_customer)
            next_customer += 1
            fields = new_fields()
            fields["email"] = fields["email"].replace("@", "_at_")
            customers.append(customer_row(cid, "INSERT", day + 1000, fields))
        if b in (2, 5):
            cid = str(next_customer)
            next_customer += 1
            customers.append(customer_row(cid, None, day + 2000, new_fields()))
        if b in (1, 3):
            cid = str(next_customer)
            next_customer += 1
            fields = new_fields()
            fields["address"] = None
            active[cid] = fields
            customers.append(customer_row(cid, "INSERT", day + 3000, fields))
        customers.sort(key=lambda r: r["timestamp"])
        out["customers"].append(customers)

        orders, new_orders = [], []
        for _ in range(rng.randrange(16, 25)):
            oid = str(next_order)
            next_order += 1
            ts = day + rng.randrange(0, 86400)
            orders.append({"order_id": oid, "order_timestamp": datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc)
                           .strftime("%Y-%m-%d %H:%M:%S"), "customer_id": rng.choice(sorted(active)),
                           "notifications": "Y" if rng.random() < 0.6 else "N"})
            new_orders.append((oid, ts))
        orders.sort(key=lambda r: r["order_timestamp"])
        out["orders"].append(orders)

        status = [{"order_id": oid, "order_status": "on the way", "status_timestamp": ts + rng.randrange(3600, 36000)}
                  for oid, ts in new_orders]
        status += [{"order_id": oid, "order_status": _weighted(rng, _ORDER_STATUS_FINAL),
                    "status_timestamp": day + rng.randrange(0, 86400)} for oid, _ in previous_orders]
        if b in (1, 4):
            status.append({"order_id": new_orders[0][0], "order_status": "on the way", "status_timestamp": 1609459200})
        status.sort(key=lambda r: (r["status_timestamp"], r["order_id"]))
        out["status"].append(status)
        previous_orders = new_orders
    return out

# COMMAND ----------

# --- facts (counts computed by the pure-Python layer) ----------------------------------------------------------------------

def dataset_facts(name):
    """Deterministic counts for a dataset (see DOCUMENTED_FACTS for the pinned values)."""
    if name == "ecommerce":
        d = build_ecommerce()
        finalize = lambda events: sum(1 for e in events if e["event_name"] == "finalize")
        users_30m = d["users_30m"]
        return {
            "item_lookup": len(ITEM_CATALOG),
            "users_hist": len(d["users_hist"]),
            "users_hist_null_email": sum(1 for u in d["users_hist"] if u["email"] is None),
            "users_30m": len(users_30m),
            "users_30m_null_email": sum(1 for u in users_30m if u["email"] is None),
            "users": len(d["users_final"]),
            "events_hist": len(d["events_hist"]),
            "events_hist_users": len({e["user_id"] for e in d["events_hist"]}),
            "events_hist_purchases": finalize(d["events_hist"]),
            "events_hist_macos": sum(1 for e in d["events_hist"] if e["device"] == "macOS"),
            "events_500k_json": len(d["events_json"]),
            "events_update": len(d["events_update"]),
            "events_update_new": len(d["events_new"]),
            "events": len(d["events_all"]),
            "events_kafka": len(d["kafka_rows"]),
            "events_kafka_finalize": finalize(d["kafka_events"]),
            "events_kafka_users": len({e["user_id"] for e in d["kafka_events"]}),
            "sales_hist": len(d["sales_hist"]),
            "sales_30m": len(d["sales_30m"]),
            "sales": len(d["sales_all"]),
            "sales_csv": len(d["sales_csv"]),
            "transactions": len(d["transactions"]),
            "events_hist_distinct_event_names": len({e["event_name"] for e in d["events_hist"]}),
        }
    if name == "healthcare":
        files, patients = build_healthcare()
        return {"tracker_files": len(files), "tracker_rows": sum(len(r) for r in files.values()), "patients": len(patients),
                "non_positive_heartrate": sum(1 for r in files.values() for x in r if x["heartrate"] <= 0)}
    if name == "retail-pipeline":
        d = build_retail_pipeline()
        return {"batches": len(d["orders"]), "orders": sum(len(b) for b in d["orders"]),
                "customers_cdc": sum(len(b) for b in d["customers"]), "status": sum(len(b) for b in d["status"])}
    if name == "retail-org":
        customers, orders = build_retail_org()
        return {"customers": len(customers), "sales_orders": len(orders)}
    if name == "movie_ratings":
        return {"movies": len(build_movies())}
    if name == "flights":
        return {"departuredelays": len(build_flights())}
    if name == "nyctaxi-with-zipcodes":
        return {"trips": len(build_nyctaxi())}
    raise ValueError(f"Unknown dataset '{name}'. Available: {DATASET_NAMES}")


DATASET_NAMES = ["ecommerce", "healthcare", "movie_ratings", "nyctaxi-with-zipcodes", "flights", "retail-pipeline", "retail-org"]

# pinned by tests\test_serverless_synthetic_data.py (regenerate with dataset_facts(name) if a builder changes)
DOCUMENTED_FACTS = {
    "ecommerce": {
        "item_lookup": 12, "users_hist": 3000, "users_hist_null_email": 226, "users_30m": 710, "users_30m_null_email": 35,
        "users": 3500, "events_hist": 16906, "events_hist_users": 2000, "events_hist_purchases": 766,
        "events_hist_macos": 5857, "events_500k_json": 3896, "events_update": 2774, "events_update_new": 2714,
        "events": 19620, "events_kafka": 2252, "events_kafka_finalize": 86, "events_kafka_users": 325, "sales_hist": 766,
        "sales_30m": 109, "sales": 875, "sales_csv": 400, "transactions": 875, "events_hist_distinct_event_names": 23,
    },
    "healthcare": {"tracker_files": 12, "tracker_rows": 4032, "patients": 7, "non_positive_heartrate": 41},
    "retail-pipeline": {"batches": 10, "orders": 189, "customers_cdc": 173, "status": 359},
    "retail-org": {"customers": 100, "sales_orders": 300},
    "movie_ratings": {"movies": 60},
    "flights": {"departuredelays": 3000},
    "nyctaxi-with-zipcodes": {"trips": 2000},
}

# COMMAND ----------

# --- writer layer (Spark + /Volumes files) -----------------------------------------------------------------------------------

def _event_to_row(e):
    return (e["device"], e["ecommerce"], e["event_name"], e["event_previous_timestamp"], e["event_timestamp"], e["geo"],
            e["items"], e["traffic_source"], e["user_first_touch_timestamp"], e["user_id"])


def _sale_to_row(s):
    return (s["order_id"], s["email"], s["transaction_timestamp"], s["total_item_quantity"],
            s["purchase_revenue_in_usd"], s["unique_items"], s["items"])


def _user_to_row(u, with_updated=False):
    row = (u["user_id"], u["user_first_touch_timestamp"], u["email"])
    return row + (u["updated"],) if with_updated else row


def _kafka_to_row(r):
    return (r["key"], r["offset"], r["partition"], r["timestamp"], r["topic"], r["value"])


def _write_text(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)


def _write_df(rows, ddl, path, fmt, files=1):
    writer = spark.createDataFrame(rows, ddl).coalesce(files).write.mode("overwrite")
    writer.format(fmt).save(path)


def _csv_text(header, rows, delimiter=",", escape=False):
    buffer = io.StringIO()
    kwargs = {"escapechar": "\\", "doublequote": False} if escape else {}
    writer = csv.writer(buffer, delimiter=delimiter, lineterminator="\n", **kwargs)
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue()


def _gen_ecommerce(root):
    d = build_ecommerce()
    delta, raw = f"{root}/delta", f"{root}/raw"
    events = lambda rows: [_event_to_row(e) for e in rows]
    sales = lambda rows: [_sale_to_row(s) for s in rows]
    item_rows = [(i, n, p) for i, n, p in ITEM_CATALOG]
    users_updated = lambda rows: [_user_to_row(u, True) for u in rows]
    kafka = [_kafka_to_row(r) for r in d["kafka_rows"]]

    _write_df(events(d["events_hist"]), EVENTS_DDL, f"{delta}/events_hist", "delta")
    _write_df(sales(d["sales_hist"]), SALES_DDL, f"{delta}/sales_hist", "delta")
    _write_df(users_updated(d["users_hist"]), USERS_UPDATED_DDL, f"{delta}/users_hist", "delta")
    _write_df(item_rows, ITEM_LOOKUP_DDL, f"{delta}/item_lookup", "delta")
    _write_df(kafka, KAFKA_DDL, f"{delta}/events_raw", "delta")
    _write_df(events(d["events_all"]), EVENTS_DDL, f"{delta}/events", "delta")
    _write_df(sales(d["sales_all"]), SALES_DDL, f"{delta}/sales", "delta")
    _write_df(users_updated(d["users_final"]), USERS_UPDATED_DDL, f"{delta}/users", "delta")
    _write_df(d["transactions"], TRANSACTIONS_DDL, f"{delta}/transactions", "delta")
    _write_df(events(d["events_update"]), EVENTS_DDL, f"{delta}/events_update", "delta")
    update_rows = [dict(u, updated=_UPDATED_TS) for u in d["users_30m"]]
    _write_df(users_updated(update_rows), USERS_UPDATED_DDL, f"{delta}/users_update", "delta")

    _write_df(events(d["events_hist"]), EVENTS_DDL, f"{raw}/events-historical", "parquet")
    _write_df(sales(d["sales_hist"]), SALES_DDL, f"{raw}/sales-historical", "parquet")
    _write_df(sales(d["sales_30m"]), SALES_DDL, f"{raw}/sales-30m", "parquet")
    _write_df([_user_to_row(u) for u in d["users_hist"]], USERS_DDL, f"{raw}/users-historical", "parquet")
    _write_df([_user_to_row(u) for u in d["users_30m"]], USERS_DDL, f"{raw}/users-30m", "parquet")
    _write_df(item_rows, ITEM_LOOKUP_DDL, f"{raw}/item-lookup", "parquet")

    _write_text(f"{raw}/events-500k-json/part-00000.json", _jsonl(d["events_json"]))
    for number, rows in enumerate(d["kafka_files"]):
        _write_text(f"{raw}/events-kafka/{number:03d}.json", _jsonl([_kafka_json_line(r) for r in rows]))
    users_csv = [(u["user_id"], u["user_first_touch_timestamp"], u["email"] or "") for u in d["users_hist"]]
    _write_text(f"{raw}/users-500k-csv/part-00000.csv",
                _csv_text(["user_id", "user_first_touch_timestamp", "email"], users_csv, delimiter="\t"))
    sales_header = ["order_id", "email", "transaction_timestamp", "total_item_quantity", "purchase_revenue_in_usd",
                    "unique_items", "items"]
    for number in range(4):
        chunk = d["sales_csv"][number * 100:(number + 1) * 100]
        csv_rows = [(s["order_id"], s["email"], s["transaction_timestamp"], s["total_item_quantity"],
                     s["purchase_revenue_in_usd"], s["unique_items"], json.dumps(s["items"], separators=(",", ":")))
                    for s in chunk]
        _write_text(f"{raw}/sales-csv/{number:03d}.csv", _csv_text(sales_header, csv_rows, delimiter="|", escape=True))
    product_files = ["part-00000-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2367-1-c000.csv",
                     "part-00001-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2368-1-c000.csv",
                     "part-00002-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2369-1-c000.csv",
                     "part-00003-tid-1663954264736839188-daf30e86-5967-4173-b9ae-d1481d3506db-2370-1-c000.csv"]
    for number, file_name in enumerate(product_files):
        rows = [(i, n, float(p)) for i, n, p in ITEM_CATALOG[number * 3:(number + 1) * 3]]
        _write_text(f"{raw}/products-csv/{file_name}", _csv_text(["item_id", "name", "price"], rows))


def _gen_healthcare(root):
    files, patients = build_healthcare()
    for file_name, rows in files.items():
        _write_text(f"{root}/tracker/streaming/{file_name}", _jsonl(rows))
    _write_text(f"{root}/patient/patient_info.csv", _csv_text(["mrn", "name"], patients))


def _gen_movie_ratings(root):
    _write_text(f"{root}/movies.csv", _csv_text(["title", "year", "genre", "director", "budget", "rating", "votes"],
                                                build_movies()))


def _gen_flights(root):
    _write_text(f"{root}/departuredelays.csv", _csv_text(["date", "delay", "distance", "origin", "destination"],
                                                         build_flights()))


def _gen_nyctaxi(root):
    _write_df(build_nyctaxi(), NYCTAXI_DDL, f"{root}/data", "delta", files=2)


def _gen_retail_pipeline(root):
    d = build_retail_pipeline()
    for topic, batches in d.items():
        for number, rows in enumerate(batches):
            _write_text(f"{root}/{topic}/stream_json/{number:02d}.json", _jsonl(rows))


def _gen_retail_org(root):
    customers, orders = build_retail_org()
    header = list(customers[0])
    _write_text(f"{root}/customers/customers.csv", _csv_text(header, [[c[k] for k in header] for c in customers]))
    _write_text(f"{root}/sales_orders/part-00000.json", _jsonl(orders))


_GENERATORS = {
    "ecommerce": _gen_ecommerce,
    "healthcare": _gen_healthcare,
    "movie_ratings": _gen_movie_ratings,
    "nyctaxi-with-zipcodes": _gen_nyctaxi,
    "flights": _gen_flights,
    "retail-pipeline": _gen_retail_pipeline,
    "retail-org": _gen_retail_org,
}


def generate_dataset(DA, name):
    """Creates <DA.paths.datasets>/<name> once (idempotent). Returns True if it was generated, False if it already existed."""
    if name not in _GENERATORS:
        raise ValueError(f"Unknown dataset '{name}'. Available: {DATASET_NAMES}")
    root = f"{DA.paths.datasets}/{name}"
    marker = f"{root}/{_MARKER}"
    if os.path.exists(marker):
        return False
    print(f"Generating the synthetic dataset \"{name}\" in {root}", end="...")
    start = time.time()
    try:
        dbutils.fs.rm(root, True)  # clear leftovers of an interrupted run
    except Exception:
        pass  # nothing to clear
    os.makedirs(root, exist_ok=True)
    _GENERATORS[name](root)
    _write_text(marker, json.dumps({"dataset": name, "version": 1, "facts": dataset_facts(name)}, default=str))
    print(f"done ({time.time() - start:.0f} seconds)")
    return True
