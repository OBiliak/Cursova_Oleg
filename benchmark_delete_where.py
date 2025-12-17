import argparse
import csv
import random
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Tuple, Optional

import mysql.connector
from mysql.connector import Error as MySQLError
from pymongo import MongoClient


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


class timer:
    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.t1 = time.perf_counter()

    @property
    def seconds(self) -> float:
        return self.t1 - self.t0


def connect_mysql(host: str, port: int, user: str, password: str, database: str):
    return mysql.connector.connect(
        host=host, port=port, user=user, password=password, database=database, autocommit=True
    )


def connect_mongo(uri: str, db_name: str):
    client = MongoClient(uri)
    return client, client[db_name]


def summarize(values: List[float]) -> Dict[str, float]:
    if not values:
        return {"avg": 0.0, "p50": 0.0, "p95": 0.0}
    s = sorted(values)
    n = len(s)

    def pct(p: float) -> float:
        k = int(round((p / 100.0) * (n - 1)))
        return s[max(0, min(n - 1, k))]

    return {"avg": sum(s) / n, "p50": pct(50), "p95": pct(95)}


def chunked(lst: List[Any], size: int) -> List[List[Any]]:
    return [lst[i:i + size] for i in range(0, len(lst), size)]


def placeholders(n: int) -> str:
    return ",".join(["%s"] * n)


def rand_date_window(rng: random.Random, start_dt: datetime, end_dt: datetime, days: int = 60) -> Tuple[datetime, datetime]:
    total_days = (end_dt - start_dt).days - days
    a = start_dt + timedelta(days=rng.randint(0, max(1, total_days)))
    b = a + timedelta(days=days)
    return a, b


def mysql_select_ids(cur, sql: str, params: Tuple[Any, ...]) -> List[int]:
    cur.execute(sql, params)
    return [row[0] for row in cur.fetchall()]


def mysql_fetch_orders_and_items(cur, order_ids: List[int]) -> Tuple[List[Tuple], List[Tuple]]:
    if not order_ids:
        return [], []

    in_sql = placeholders(len(order_ids))

    cur.execute(
        f"SELECT id, user_id, status, total_amount, created_at FROM orders WHERE id IN ({in_sql})",
        tuple(order_ids),
    )
    orders = cur.fetchall()

    cur.execute(
        f"SELECT id, order_id, product_id, quantity, unit_price FROM order_items WHERE order_id IN ({in_sql})",
        tuple(order_ids),
    )
    items = cur.fetchall()

    return orders, items


def mysql_delete_orders_and_items(cur, order_ids: List[int]) -> int:
    if not order_ids:
        return 0

    in_sql = placeholders(len(order_ids))

    cur.execute(f"DELETE FROM order_items WHERE order_id IN ({in_sql})", tuple(order_ids))
    cur.execute(f"DELETE FROM orders WHERE id IN ({in_sql})", tuple(order_ids))

    return cur.rowcount  # rowcount від останнього statement (orders)


def mysql_restore_orders_and_items(cur, orders: List[Tuple], items: List[Tuple]) -> None:
    if orders:
        cur.executemany(
            "INSERT INTO orders (id, user_id, status, total_amount, created_at) VALUES (%s,%s,%s,%s,%s)",
            orders,
        )
    if items:
        cur.executemany(
            "INSERT INTO order_items (id, order_id, product_id, quantity, unit_price) VALUES (%s,%s,%s,%s,%s)",
            items,
        )


def mongo_select_docs(db, flt: Dict[str, Any], limit: int) -> List[Dict[str, Any]]:
    return list(db.orders.find(flt).limit(limit))


def mongo_delete_by_order_ids(db, order_ids: List[int]) -> int:
    if not order_ids:
        return 0
    res = db.orders.delete_many({"orderId": {"$in": order_ids}})
    return int(res.deleted_count)


def mongo_restore_docs(db, docs: List[Dict[str, Any]]) -> None:
    if docs:
        db.orders.insert_many(docs, ordered=False)


def main() -> None:
    ap = argparse.ArgumentParser()

    ap.add_argument("--mysql-host", default="localhost")
    ap.add_argument("--mysql-port", type=int, default=3306)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-password", default="0654981ad")
    ap.add_argument("--mysql-db", default="perf_compare")

    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    ap.add_argument("--mongo-db", default="perf_compare")

    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--warmup", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--target", type=int, default=5000)
    ap.add_argument("--log-file", default="delete_where_timings.csv")

    args = ap.parse_args()
    rng = random.Random(args.seed)

    statuses = ["new", "paid", "shipped", "cancelled"]

    # Під твій генератор дат
    start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end_dt = datetime(2025, 12, 31, tzinfo=timezone.utc)

    # Сценарії:
    # indexed:
    # 1) WHERE status = ?   (status є в індексі status+createdAt у Mongo, і зазвичай індексується в MySQL або через composite)
    # 2) WHERE created_at BETWEEN a,b  (createdAt індексований)
    # nonindexed:
    # 3) WHERE total_amount >= X / totalAmount >= X (без індексу)
    # 4) WHERE total_amount BETWEEN a,b (без індексу) — варіант “range без індексу”
    scenarios = [
        ("delete_orders_by_status_indexed", "indexed"),
        ("delete_orders_by_date_indexed", "indexed"),
        ("delete_orders_by_total_ge_nonindexed", "nonindexed"),
        ("delete_orders_by_total_range_nonindexed", "nonindexed"),
    ]

    mysql_times: Dict[str, List[float]] = {name: [] for name, _ in scenarios}
    mongo_times: Dict[str, List[float]] = {name: [] for name, _ in scenarios}

    try:
        mysql_conn = connect_mysql(
            args.mysql_host, args.mysql_port, args.mysql_user, args.mysql_password, args.mysql_db
        )
    except MySQLError as e:
        raise SystemExit(f"MySQL connect error: {e}")

    mongo_client, mongo_db = connect_mongo(args.mongo_uri, args.mongo_db)

    with open(args.log_file, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "timestamp", "db", "scenario", "kind", "run_no",
            "delete_seconds", "restore_seconds",
            "target_selected", "deleted_count"
        ])

        try:
            mysql_cur = mysql_conn.cursor()

            for scenario_name, kind in scenarios:
                # warmup (вимірювання не записуємо)
                for _ in range(args.warmup):
                    # підбираємо умову
                    if scenario_name == "delete_orders_by_status_indexed":
                        s = rng.choice(statuses)
                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE status=%s LIMIT %s",
                            (s, args.target),
                        )
                        if ids:
                            orders, items = mysql_fetch_orders_and_items(mysql_cur, ids)
                            mysql_delete_orders_and_items(mysql_cur, ids)
                            mysql_restore_orders_and_items(mysql_cur, orders, items)

                        docs = mongo_select_docs(mongo_db, {"status": s}, args.target)
                        if docs:
                            oids = [d["orderId"] for d in docs]
                            mongo_delete_by_order_ids(mongo_db, oids)
                            mongo_restore_docs(mongo_db, docs)

                    elif scenario_name == "delete_orders_by_date_indexed":
                        a, b = rand_date_window(rng, start_dt, end_dt, 90)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE created_at BETWEEN %s AND %s LIMIT %s",
                            (a_mysql, b_mysql, args.target),
                        )
                        if ids:
                            orders, items = mysql_fetch_orders_and_items(mysql_cur, ids)
                            mysql_delete_orders_and_items(mysql_cur, ids)
                            mysql_restore_orders_and_items(mysql_cur, orders, items)

                        docs = mongo_select_docs(mongo_db, {"createdAt": {"$gte": a, "$lte": b}}, args.target)
                        if docs:
                            oids = [d["orderId"] for d in docs]
                            mongo_delete_by_order_ids(mongo_db, oids)
                            mongo_restore_docs(mongo_db, docs)

                    elif scenario_name == "delete_orders_by_total_ge_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE total_amount >= %s LIMIT %s",
                            (thr, args.target),
                        )
                        if ids:
                            orders, items = mysql_fetch_orders_and_items(mysql_cur, ids)
                            mysql_delete_orders_and_items(mysql_cur, ids)
                            mysql_restore_orders_and_items(mysql_cur, orders, items)

                        docs = mongo_select_docs(mongo_db, {"totalAmount": {"$gte": thr}}, args.target)
                        if docs:
                            oids = [d["orderId"] for d in docs]
                            mongo_delete_by_order_ids(mongo_db, oids)
                            mongo_restore_docs(mongo_db, docs)

                    elif scenario_name == "delete_orders_by_total_range_nonindexed":
                        lo = round(rng.uniform(100.0, 2000.0), 2)
                        hi = lo + round(rng.uniform(10.0, 200.0), 2)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE total_amount BETWEEN %s AND %s LIMIT %s",
                            (lo, hi, args.target),
                        )
                        if ids:
                            orders, items = mysql_fetch_orders_and_items(mysql_cur, ids)
                            mysql_delete_orders_and_items(mysql_cur, ids)
                            mysql_restore_orders_and_items(mysql_cur, orders, items)

                        docs = mongo_select_docs(mongo_db, {"totalAmount": {"$gte": lo, "$lte": hi}}, args.target)
                        if docs:
                            oids = [d["orderId"] for d in docs]
                            mongo_delete_by_order_ids(mongo_db, oids)
                            mongo_restore_docs(mongo_db, docs)

                # measured runs
                for run_no in range(1, args.runs + 1):
                    target_selected = 0

                    if scenario_name == "delete_orders_by_status_indexed":
                        s = rng.choice(statuses)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE status=%s LIMIT %s",
                            (s, args.target),
                        )
                        target_selected = len(ids)
                        orders, items = mysql_fetch_orders_and_items(mysql_cur, ids) if ids else ([], [])

                        with timer() as t:
                            deleted_mysql = mysql_delete_orders_and_items(mysql_cur, ids)
                        delete_sec_mysql = t.seconds

                        with timer() as t:
                            mysql_restore_orders_and_items(mysql_cur, orders, items)
                        restore_sec_mysql = t.seconds

                        mysql_times[scenario_name].append(delete_sec_mysql)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no,
                                    f"{delete_sec_mysql:.6f}", f"{restore_sec_mysql:.6f}",
                                    target_selected, target_selected])

                        docs = mongo_select_docs(mongo_db, {"status": s}, args.target)
                        oids = [d["orderId"] for d in docs]
                        target_selected = len(oids)

                        with timer() as t:
                            deleted_mongo = mongo_delete_by_order_ids(mongo_db, oids)
                        delete_sec_mongo = t.seconds

                        with timer() as t:
                            mongo_restore_docs(mongo_db, docs)
                        restore_sec_mongo = t.seconds

                        mongo_times[scenario_name].append(delete_sec_mongo)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no,
                                    f"{delete_sec_mongo:.6f}", f"{restore_sec_mongo:.6f}",
                                    target_selected, deleted_mongo])

                    elif scenario_name == "delete_orders_by_date_indexed":
                        a, b = rand_date_window(rng, start_dt, end_dt, 90)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE created_at BETWEEN %s AND %s LIMIT %s",
                            (a_mysql, b_mysql, args.target),
                        )
                        target_selected = len(ids)
                        orders, items = mysql_fetch_orders_and_items(mysql_cur, ids) if ids else ([], [])

                        with timer() as t:
                            mysql_delete_orders_and_items(mysql_cur, ids)
                        delete_sec_mysql = t.seconds

                        with timer() as t:
                            mysql_restore_orders_and_items(mysql_cur, orders, items)
                        restore_sec_mysql = t.seconds

                        mysql_times[scenario_name].append(delete_sec_mysql)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no,
                                    f"{delete_sec_mysql:.6f}", f"{restore_sec_mysql:.6f}",
                                    target_selected, target_selected])

                        docs = mongo_select_docs(mongo_db, {"createdAt": {"$gte": a, "$lte": b}}, args.target)
                        oids = [d["orderId"] for d in docs]
                        target_selected = len(oids)

                        with timer() as t:
                            deleted_mongo = mongo_delete_by_order_ids(mongo_db, oids)
                        delete_sec_mongo = t.seconds

                        with timer() as t:
                            mongo_restore_docs(mongo_db, docs)
                        restore_sec_mongo = t.seconds

                        mongo_times[scenario_name].append(delete_sec_mongo)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no,
                                    f"{delete_sec_mongo:.6f}", f"{restore_sec_mongo:.6f}",
                                    target_selected, deleted_mongo])

                    elif scenario_name == "delete_orders_by_total_ge_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE total_amount >= %s LIMIT %s",
                            (thr, args.target),
                        )
                        target_selected = len(ids)
                        orders, items = mysql_fetch_orders_and_items(mysql_cur, ids) if ids else ([], [])

                        with timer() as t:
                            mysql_delete_orders_and_items(mysql_cur, ids)
                        delete_sec_mysql = t.seconds

                        with timer() as t:
                            mysql_restore_orders_and_items(mysql_cur, orders, items)
                        restore_sec_mysql = t.seconds

                        mysql_times[scenario_name].append(delete_sec_mysql)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no,
                                    f"{delete_sec_mysql:.6f}", f"{restore_sec_mysql:.6f}",
                                    target_selected, target_selected])

                        docs = mongo_select_docs(mongo_db, {"totalAmount": {"$gte": thr}}, args.target)
                        oids = [d["orderId"] for d in docs]
                        target_selected = len(oids)

                        with timer() as t:
                            deleted_mongo = mongo_delete_by_order_ids(mongo_db, oids)
                        delete_sec_mongo = t.seconds

                        with timer() as t:
                            mongo_restore_docs(mongo_db, docs)
                        restore_sec_mongo = t.seconds

                        mongo_times[scenario_name].append(delete_sec_mongo)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no,
                                    f"{delete_sec_mongo:.6f}", f"{restore_sec_mongo:.6f}",
                                    target_selected, deleted_mongo])

                    elif scenario_name == "delete_orders_by_total_range_nonindexed":
                        lo = round(rng.uniform(100.0, 2000.0), 2)
                        hi = lo + round(rng.uniform(10.0, 200.0), 2)

                        ids = mysql_select_ids(
                            mysql_cur,
                            "SELECT id FROM orders WHERE total_amount BETWEEN %s AND %s LIMIT %s",
                            (lo, hi, args.target),
                        )
                        target_selected = len(ids)
                        orders, items = mysql_fetch_orders_and_items(mysql_cur, ids) if ids else ([], [])

                        with timer() as t:
                            mysql_delete_orders_and_items(mysql_cur, ids)
                        delete_sec_mysql = t.seconds

                        with timer() as t:
                            mysql_restore_orders_and_items(mysql_cur, orders, items)
                        restore_sec_mysql = t.seconds

                        mysql_times[scenario_name].append(delete_sec_mysql)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no,
                                    f"{delete_sec_mysql:.6f}", f"{restore_sec_mysql:.6f}",
                                    target_selected, target_selected])

                        docs = mongo_select_docs(mongo_db, {"totalAmount": {"$gte": lo, "$lte": hi}}, args.target)
                        oids = [d["orderId"] for d in docs]
                        target_selected = len(oids)

                        with timer() as t:
                            deleted_mongo = mongo_delete_by_order_ids(mongo_db, oids)
                        delete_sec_mongo = t.seconds

                        with timer() as t:
                            mongo_restore_docs(mongo_db, docs)
                        restore_sec_mongo = t.seconds

                        mongo_times[scenario_name].append(delete_sec_mongo)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no,
                                    f"{delete_sec_mongo:.6f}", f"{restore_sec_mongo:.6f}",
                                    target_selected, deleted_mongo])

            mysql_cur.close()

        finally:
            mysql_conn.close()
            mongo_client.close()

    print("Done. CSV:", args.log_file)
    print()

    for scenario_name, kind in scenarios:
        ms = summarize(mysql_times[scenario_name])
        mg = summarize(mongo_times[scenario_name])
        print(f"{scenario_name} ({kind})")
        print(f"  mysql delete: avg={ms['avg']:.6f}s p50={ms['p50']:.6f}s p95={ms['p95']:.6f}s")
        print(f"  mongo delete: avg={mg['avg']:.6f}s p50={mg['p50']:.6f}s p95={mg['p95']:.6f}s")
        print()


if __name__ == "__main__":
    main()
