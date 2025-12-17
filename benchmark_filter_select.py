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


def mysql_fetchall(cur, sql: str, params: Tuple[Any, ...]) -> int:
    cur.execute(sql, params)
    rows = cur.fetchall()
    return len(rows)


def mongo_fetchall(db, collection: str, flt: Dict[str, Any], limit: int) -> int:
    docs = list(db[collection].find(flt, projection={"_id": 1}).limit(limit))
    return len(docs)


def summarize(values: List[float]) -> Dict[str, float]:
    if not values:
        return {"avg": 0.0, "p50": 0.0, "p95": 0.0}
    s = sorted(values)
    n = len(s)

    def pct(p: float) -> float:
        k = int(round((p / 100.0) * (n - 1)))
        return s[max(0, min(n - 1, k))]

    return {
        "avg": sum(s) / n,
        "p50": pct(50),
        "p95": pct(95)
    }


def main() -> None:
    ap = argparse.ArgumentParser()

    ap.add_argument("--mysql-host", default="localhost")
    ap.add_argument("--mysql-port", type=int, default=3306)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-password", default="0654981ad")
    ap.add_argument("--mysql-db", default="perf_compare")

    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    ap.add_argument("--mongo-db", default="perf_compare")

    ap.add_argument("--runs", type=int, default=30)
    ap.add_argument("--warmup", type=int, default=5)
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--seed", type=int, default=42)

    ap.add_argument("--log-file", default="filter_select_timings.csv")

    args = ap.parse_args()

    rng = random.Random(args.seed)

    # Значення для фільтрів
    countries = ["UA", "PL", "DE", "FR", "IT", "ES", "GB", "US", "CA", "CZ"]
    statuses = ["new", "paid", "shipped", "cancelled"]

    # Діапазон дат (під твій генератор: 2024-01-01 .. 2025-12-31)
    start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end_dt = datetime(2025, 12, 31, tzinfo=timezone.utc)

    def rand_date_window(days: int = 30) -> Tuple[datetime, datetime]:
        total_days = (end_dt - start_dt).days - days
        if total_days < 1:
            a = start_dt
        else:
            a = start_dt + timedelta(days=rng.randint(0, total_days))
        b = a + timedelta(days=days)
        return a, b

    # Сценарії:
    # Indexed:
    # 1) users.country (є індекс idx_users_country / users.country index)
    # 2) orders.status + created_at (є композитний індекс idx_orders_status_createdAt / orders(status, createdAt))
    #
    # Non-indexed:
    # 3) users.age (в нашому DDL індексу на age нема)
    # 4) orders.total_amount / totalAmount (в нашому DDL індексу на total_amount нема)

    scenarios = [
        ("users_country_indexed", "indexed"),
        ("orders_status_date_indexed", "indexed"),
        ("users_age_nonindexed", "nonindexed"),
        ("orders_total_nonindexed", "nonindexed"),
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
        w.writerow(["timestamp", "db", "scenario", "kind", "run_no", "seconds", "rows"])

        try:
            mysql_cur = mysql_conn.cursor()

            for scenario_name, kind in scenarios:
                # warmup
                for i in range(args.warmup):
                    limit = args.limit
                    if scenario_name == "users_country_indexed":
                        c = rng.choice(countries)
                        mysql_fetchall(mysql_cur, "SELECT id FROM users WHERE country=%s LIMIT %s", (c, limit))
                        mongo_fetchall(mongo_db, "users", {"country": c}, limit)

                    elif scenario_name == "orders_status_date_indexed":
                        s = rng.choice(statuses)
                        a, b = rand_date_window(30)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)
                        mysql_fetchall(
                            mysql_cur,
                            "SELECT id FROM orders WHERE status=%s AND created_at BETWEEN %s AND %s LIMIT %s",
                            (s, a_mysql, b_mysql, limit),
                        )
                        mongo_fetchall(
                            mongo_db,
                            "orders",
                            {"status": s, "createdAt": {"$gte": a, "$lte": b}},
                            limit,
                        )

                    elif scenario_name == "users_age_nonindexed":
                        lo = rng.randint(18, 60)
                        hi = min(65, lo + rng.randint(1, 5))
                        mysql_fetchall(
                            mysql_cur,
                            "SELECT id FROM users WHERE age BETWEEN %s AND %s LIMIT %s",
                            (lo, hi, limit),
                        )
                        mongo_fetchall(
                            mongo_db,
                            "users",
                            {"age": {"$gte": lo, "$lte": hi}},
                            limit,
                        )

                    elif scenario_name == "orders_total_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)
                        mysql_fetchall(
                            mysql_cur,
                            "SELECT id FROM orders WHERE total_amount >= %s LIMIT %s",
                            (thr, limit),
                        )
                        mongo_fetchall(
                            mongo_db,
                            "orders",
                            {"totalAmount": {"$gte": thr}},
                            limit,
                        )

                # measured runs
                for run_no in range(1, args.runs + 1):
                    limit = args.limit

                    if scenario_name == "users_country_indexed":
                        c = rng.choice(countries)

                        with timer() as t:
                            rows = mysql_fetchall(mysql_cur, "SELECT id FROM users WHERE country=%s LIMIT %s", (c, limit))
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                        with timer() as t:
                            rows = mongo_fetchall(mongo_db, "users", {"country": c}, limit)
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                    elif scenario_name == "orders_status_date_indexed":
                        s = rng.choice(statuses)
                        a, b = rand_date_window(30)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)

                        with timer() as t:
                            rows = mysql_fetchall(
                                mysql_cur,
                                "SELECT id FROM orders WHERE status=%s AND created_at BETWEEN %s AND %s LIMIT %s",
                                (s, a_mysql, b_mysql, limit),
                            )
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                        with timer() as t:
                            rows = mongo_fetchall(
                                mongo_db,
                                "orders",
                                {"status": s, "createdAt": {"$gte": a, "$lte": b}},
                                limit,
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                    elif scenario_name == "users_age_nonindexed":
                        lo = rng.randint(18, 60)
                        hi = min(65, lo + rng.randint(1, 5))

                        with timer() as t:
                            rows = mysql_fetchall(
                                mysql_cur,
                                "SELECT id FROM users WHERE age BETWEEN %s AND %s LIMIT %s",
                                (lo, hi, limit),
                            )
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                        with timer() as t:
                            rows = mongo_fetchall(
                                mongo_db,
                                "users",
                                {"age": {"$gte": lo, "$lte": hi}},
                                limit,
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                    elif scenario_name == "orders_total_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)

                        with timer() as t:
                            rows = mysql_fetchall(
                                mysql_cur,
                                "SELECT id FROM orders WHERE total_amount >= %s LIMIT %s",
                                (thr, limit),
                            )
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

                        with timer() as t:
                            rows = mongo_fetchall(
                                mongo_db,
                                "orders",
                                {"totalAmount": {"$gte": thr}},
                                limit,
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", rows])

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
        print(f"  mysql: avg={ms['avg']:.6f}s p50={ms['p50']:.6f}s p95={ms['p95']:.6f}s")
        print(f"  mongo: avg={mg['avg']:.6f}s p50={mg['p50']:.6f}s p95={mg['p95']:.6f}s")
        print()


if __name__ == "__main__":
    main()
