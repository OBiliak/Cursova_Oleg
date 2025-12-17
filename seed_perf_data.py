import argparse
import csv
import random
import string
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Tuple, Optional

import mysql.connector
from mysql.connector import Error as MySQLError
from pymongo import MongoClient, ASCENDING
from pymongo.errors import BulkWriteError, CollectionInvalid


COUNTRIES = ["UA", "PL", "DE", "FR", "IT", "ES", "GB", "US", "CA", "CZ"]
STATUSES = ["new", "paid", "shipped", "cancelled"]
CATEGORIES = ["electronics", "books", "clothes", "home", "sports", "beauty"]


def rand_name(rng: random.Random) -> str:
    first = rng.choice(["Oleg", "Ivan", "Andrii", "Maksym", "Danylo", "Anna", "Olena", "Iryna", "Kateryna"])
    last = rng.choice(["Biliak", "Shevchenko", "Kovalenko", "Bondarenko", "Melnyk", "Polishchuk", "Tkachenko"])
    return f"{first} {last}"


def rand_email(rng: random.Random, i: int) -> str:
    return f"user{i}@example.com"


def rand_sku(rng: random.Random, i: int) -> str:
    suffix = "".join(rng.choices(string.ascii_uppercase + string.digits, k=6))
    return f"SKU-{i}-{suffix}"


def rand_datetime(rng: random.Random, start: datetime, end: datetime) -> datetime:
    delta = int((end - start).total_seconds())
    return start + timedelta(seconds=rng.randint(0, delta))


def connect_mysql(host: str, port: int, user: str, password: str, database: str):
    return mysql.connector.connect(
        host=host, port=port, user=user, password=password, database=database, autocommit=False
    )


def connect_mongo(uri: str, db_name: str):
    client = MongoClient(uri)
    return client, client[db_name]


def reset_mysql(cur) -> None:
    cur.execute("SET FOREIGN_KEY_CHECKS=0;")
    for t in ["order_items", "orders", "products", "users"]:
        cur.execute(f"TRUNCATE TABLE {t};")
    cur.execute("SET FOREIGN_KEY_CHECKS=1;")


def reset_mongo(db) -> None:
    for name in ["users", "products", "orders"]:
        if name in db.list_collection_names():
            db[name].drop()


def ensure_collection(db, name: str) -> None:
    if name in db.list_collection_names():
        return
    try:
        db.create_collection(name)
    except CollectionInvalid:
        pass


def ensure_mongo_indexes(db) -> None:
    ensure_collection(db, "users")
    ensure_collection(db, "products")
    ensure_collection(db, "orders")

    db.users.create_index([("email", ASCENDING)], unique=True, name="uq_users_email")
    db.users.create_index([("country", ASCENDING)], name="idx_users_country")
    db.users.create_index([("createdAt", ASCENDING)], name="idx_users_createdAt")

    db.products.create_index([("sku", ASCENDING)], unique=True, name="uq_products_sku")
    db.products.create_index([("category", ASCENDING)], name="idx_products_category")
    db.products.create_index([("price", ASCENDING)], name="idx_products_price")

    db.orders.create_index([("userId", ASCENDING)], name="idx_orders_userId")
    db.orders.create_index([("status", ASCENDING), ("createdAt", ASCENDING)], name="idx_orders_status_createdAt")
    db.orders.create_index([("createdAt", ASCENDING)], name="idx_orders_createdAt")
    db.orders.create_index([("items.productId", ASCENDING)], name="idx_orders_items_productId")


def generate_users(rng: random.Random, n_users: int, start: datetime, end: datetime) -> List[Tuple]:
    rows = []
    for i in range(1, n_users + 1):
        rows.append((
            i,
            rand_email(rng, i),
            rand_name(rng),
            rng.randint(18, 65),
            rng.choice(COUNTRIES),
            rand_datetime(rng, start, end).replace(tzinfo=None)
        ))
    return rows


def generate_products(rng: random.Random, n_products: int, start: datetime, end: datetime) -> List[Tuple]:
    rows = []
    for i in range(1, n_products + 1):
        price = round(rng.uniform(5.0, 5000.0), 2)
        rows.append((
            i,
            rand_sku(rng, i),
            f"Product {i}",
            rng.choice(CATEGORIES),
            price,
            rand_datetime(rng, start, end).replace(tzinfo=None)
        ))
    return rows


def insert_mysql_users(cur, users: List[Tuple]) -> None:
    sql = """
        INSERT INTO users (id, email, full_name, age, country, created_at)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    cur.executemany(sql, users)


def insert_mysql_products(cur, products: List[Tuple]) -> None:
    sql = """
        INSERT INTO products (id, sku, name, category, price, created_at)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    cur.executemany(sql, products)


def insert_mongo_users(db, users: List[Tuple]) -> None:
    docs = []
    for (id_, email, full_name, age, country, created_at) in users:
        docs.append({
            "_id": id_,
            "email": email,
            "fullName": full_name,
            "age": age,
            "country": country,
            "createdAt": created_at.replace(tzinfo=timezone.utc)
        })
    if docs:
        db.users.insert_many(docs, ordered=False)


def insert_mongo_products(db, products: List[Tuple]) -> None:
    docs = []
    for (id_, sku, name, category, price, created_at) in products:
        docs.append({
            "_id": id_,
            "sku": sku,
            "name": name,
            "category": category,
            "price": float(price),
            "createdAt": created_at.replace(tzinfo=timezone.utc)
        })
    if docs:
        db.products.insert_many(docs, ordered=False)


def generate_orders_batch(
    rng: random.Random,
    order_id_start: int,
    batch_size: int,
    n_users: int,
    n_products: int,
    start: datetime,
    end: datetime
) -> Tuple[List[Tuple], List[Tuple], List[Dict[str, Any]]]:
    mysql_orders: List[Tuple] = []
    mysql_items: List[Tuple] = []
    mongo_orders: List[Dict[str, Any]] = []

    tmp_item_id = 1
    for oid in range(order_id_start, order_id_start + batch_size):
        user_id = rng.randint(1, n_users)
        status = rng.choice(STATUSES)
        created_at = rand_datetime(rng, start, end)
        items_count = rng.randint(1, 5)

        items = []
        total = 0.0
        for _ in range(items_count):
            pid = rng.randint(1, n_products)
            qty = rng.randint(1, 4)
            unit_price = round(rng.uniform(5.0, 5000.0), 2)
            total += qty * unit_price
            items.append({"productId": pid, "quantity": qty, "unitPrice": unit_price})

        total = round(total, 2)

        mysql_orders.append((oid, user_id, status, total, created_at.replace(tzinfo=None)))

        for it in items:
            mysql_items.append((tmp_item_id, oid, it["productId"], it["quantity"], it["unitPrice"]))
            tmp_item_id += 1

        mongo_orders.append({
            "orderId": oid,
            "userId": user_id,
            "status": status,
            "totalAmount": total,
            "createdAt": created_at.replace(tzinfo=timezone.utc),
            "items": items
        })

    return mysql_orders, mysql_items, mongo_orders


def insert_mysql_orders(cur, orders: List[Tuple]) -> None:
    sql = """
        INSERT INTO orders (id, user_id, status, total_amount, created_at)
        VALUES (%s, %s, %s, %s, %s)
    """
    cur.executemany(sql, orders)


def insert_mysql_items(cur, items: List[Tuple]) -> None:
    sql = """
        INSERT INTO order_items (id, order_id, product_id, quantity, unit_price)
        VALUES (%s, %s, %s, %s, %s)
    """
    cur.executemany(sql, items)


def insert_mongo_orders(db, orders: List[Dict[str, Any]]) -> None:
    if orders:
        db.orders.insert_many(orders, ordered=False)


@dataclass
class TimingRow:
    phase: str
    batch_no: Optional[int]
    records: int
    seconds: float


class TimingLogger:
    def __init__(self, path: str):
        self.path = path
        self.rows: List[TimingRow] = []
        self._file = None
        self._writer = None

    def __enter__(self):
        self._file = open(self.path, "w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        self._writer.writerow(["timestamp", "phase", "batch_no", "records", "seconds"])
        return self

    def log(self, phase: str, seconds: float, records: int = 0, batch_no: Optional[int] = None) -> None:
        ts = datetime.now().isoformat(timespec="seconds")
        self.rows.append(TimingRow(phase=phase, batch_no=batch_no, records=records, seconds=seconds))
        self._writer.writerow([ts, phase, "" if batch_no is None else batch_no, records, f"{seconds:.6f}"])
        self._file.flush()

    def __exit__(self, exc_type, exc, tb):
        if self._file:
            self._file.close()


class timer:
    def __init__(self):
        self.start = 0.0
        self.end = 0.0

    def __enter__(self):
        self.start = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.end = time.perf_counter()

    @property
    def seconds(self) -> float:
        return self.end - self.start


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", choices=["10k", "100k", "1m"], default="10k")
    ap.add_argument("--mysql-host", default="localhost")
    ap.add_argument("--mysql-port", type=int, default=3306)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-password", default="0654981ad")
    ap.add_argument("--mysql-db", default="perf_compare")
    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    ap.add_argument("--mongo-db", default="perf_compare")
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--batch-orders", type=int, default=5000)
    ap.add_argument("--log-file", default="perf_seed_timings.csv")
    args = ap.parse_args()

    if args.scale == "10k":
        n_orders = 10_000
    elif args.scale == "100k":
        n_orders = 100_000
    else:
        n_orders = 1_000_000

    n_users = max(1000, n_orders // 10)
    n_products = max(1000, n_orders // 50)

    rng = random.Random(args.seed)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end = datetime(2025, 12, 31, tzinfo=timezone.utc)

    try:
        mysql_conn = connect_mysql(
            args.mysql_host, args.mysql_port, args.mysql_user, args.mysql_password, args.mysql_db
        )
    except MySQLError as e:
        raise SystemExit(f"MySQL connect error: {e}")

    mongo_client, mongo_db = connect_mongo(args.mongo_uri, args.mongo_db)

    with TimingLogger(args.log_file) as tlog:
        try:
            with mysql_conn.cursor() as cur:
                if args.reset:
                    with timer() as tt:
                        reset_mysql(cur)
                        mysql_conn.commit()
                    tlog.log("reset_mysql", tt.seconds)

                    with timer() as tt:
                        reset_mongo(mongo_db)
                    tlog.log("reset_mongo", tt.seconds)

                with timer() as tt:
                    ensure_mongo_indexes(mongo_db)
                tlog.log("ensure_mongo_indexes", tt.seconds)

                with timer() as tt:
                    users = generate_users(rng, n_users, start, end)
                tlog.log("generate_users", tt.seconds, records=n_users)

                with timer() as tt:
                    products = generate_products(rng, n_products, start, end)
                tlog.log("generate_products", tt.seconds, records=n_products)

                with timer() as tt:
                    insert_mysql_users(cur, users)
                    insert_mysql_products(cur, products)
                    mysql_conn.commit()
                tlog.log("mysql_insert_users_products", tt.seconds, records=(n_users + n_products))

                with timer() as tt:
                    try:
                        insert_mongo_users(mongo_db, users)
                    except BulkWriteError:
                        pass
                    try:
                        insert_mongo_products(mongo_db, products)
                    except BulkWriteError:
                        pass
                tlog.log("mongo_insert_users_products", tt.seconds, records=(n_users + n_products))

                order_id = 1
                global_item_id = 1
                batch_no = 0

                while order_id <= n_orders:
                    batch_no += 1
                    batch = min(args.batch_orders, n_orders - order_id + 1)

                    with timer() as tt:
                        mysql_orders, mysql_items, mongo_orders = generate_orders_batch(
                            rng=rng,
                            order_id_start=order_id,
                            batch_size=batch,
                            n_users=n_users,
                            n_products=n_products,
                            start=start,
                            end=end
                        )
                    tlog.log("generate_orders_batch", tt.seconds, records=batch, batch_no=batch_no)

                    shifted_items = []
                    for (_, oid, pid, qty, unit_price) in mysql_items:
                        shifted_items.append((global_item_id, oid, pid, qty, unit_price))
                        global_item_id += 1

                    with timer() as tt:
                        insert_mysql_orders(cur, mysql_orders)
                        insert_mysql_items(cur, shifted_items)
                        mysql_conn.commit()
                    tlog.log(
                        "mysql_insert_orders_items_batch",
                        tt.seconds,
                        records=batch,
                        batch_no=batch_no
                    )

                    with timer() as tt:
                        try:
                            insert_mongo_orders(mongo_db, mongo_orders)
                        except BulkWriteError:
                            pass
                    tlog.log(
                        "mongo_insert_orders_batch",
                        tt.seconds,
                        records=batch,
                        batch_no=batch_no
                    )

                    if batch_no % 10 == 0:
                        print(f"Progress: batch={batch_no}, orders_done={order_id + batch - 1}/{n_orders}")

                    order_id += batch

                with timer() as tt:
                    mysql_users = n_users
                    mysql_products = n_products
                    mysql_orders_cnt = n_orders
                    mysql_items_cnt = global_item_id - 1
                    mongo_users = mongo_db.users.count_documents({})
                    mongo_products = mongo_db.products.count_documents({})
                    mongo_orders_cnt = mongo_db.orders.count_documents({})
                tlog.log("final_counts", tt.seconds)

                print("Done.")
                print(f"MySQL: users={mysql_users}, products={mysql_products}, orders={mysql_orders_cnt}, items={mysql_items_cnt}")
                print(f"Mongo: users={mongo_users}, products={mongo_products}, orders={mongo_orders_cnt}")
                print(f"Timing CSV: {args.log_file}")

        finally:
            mysql_conn.close()
            mongo_client.close()


if __name__ == "__main__":
    main()
