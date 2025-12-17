import argparse
import csv
import random
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Tuple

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
    ap.add_argument("--log-file", default="bulk_update_timings.csv")

    # скільки документів/рядків хочемо зачепити оновленням
    ap.add_argument("--target", type=int, default=20000)

    args = ap.parse_args()
    rng = random.Random(args.seed)

    try:
        mysql_conn = connect_mysql(
            args.mysql_host, args.mysql_port, args.mysql_user, args.mysql_password, args.mysql_db
        )
    except MySQLError as e:
        raise SystemExit(f"MySQL connect error: {e}")

    mongo_client, mongo_db = connect_mongo(args.mongo_uri, args.mongo_db)

    statuses = ["new", "paid", "shipped", "cancelled"]

    # діапазон дат (під твій генератор)
    start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end_dt = datetime(2025, 12, 31, tzinfo=timezone.utc)

    def rand_date_window(days: int = 60) -> Tuple[datetime, datetime]:
        total_days = (end_dt - start_dt).days - days
        a = start_dt + timedelta(days=rng.randint(0, max(1, total_days)))
        b = a + timedelta(days=days)
        return a, b

    # Сценарії:
    # Indexed:
    # 1) orders: WHERE status=? SET status=? (status індексований у idx_orders_status_createdAt)
    # 2) orders: WHERE created_at BETWEEN a,b SET status=? (created_at індексований)
    #
    # Non-indexed:
    # 3) orders: WHERE total_amount >= X SET total_amount = total_amount + 1 (total_amount без індексу)
    # 4) users:  WHERE age BETWEEN a,b SET age = age + 1 (age без індексу)

    scenarios = [
        ("orders_update_by_status_indexed", "indexed"),
        ("orders_update_by_date_indexed", "indexed"),
        ("orders_update_by_total_nonindexed", "nonindexed"),
        ("users_update_by_age_nonindexed", "nonindexed"),
    ]

    mysql_times: Dict[str, List[float]] = {name: [] for name, _ in scenarios}
    mongo_times: Dict[str, List[float]] = {name: [] for name, _ in scenarios}

    with open(args.log_file, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["timestamp", "db", "scenario", "kind", "run_no", "seconds", "matched", "modified"])

        try:
            mysql_cur = mysql_conn.cursor()

            for scenario_name, kind in scenarios:
                # warmup
                for _ in range(args.warmup):
                    if scenario_name == "orders_update_by_status_indexed":
                        s_from = rng.choice(statuses)
                        s_to = rng.choice([x for x in statuses if x != s_from])

                        mysql_cur.execute(
                            "UPDATE orders SET status=%s WHERE status=%s LIMIT %s",
                            (s_to, s_from, args.target),
                        )

                        mongo_db.orders.update_many(
                            {"status": s_from},
                            {"$set": {"status": s_to}},
                            # Mongo не має LIMIT у update_many, тому target тут не гарантується
                        )

                    elif scenario_name == "orders_update_by_date_indexed":
                        a, b = rand_date_window(60)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)
                        s_to = rng.choice(statuses)

                        mysql_cur.execute(
                            "UPDATE orders SET status=%s WHERE created_at BETWEEN %s AND %s LIMIT %s",
                            (s_to, a_mysql, b_mysql, args.target),
                        )

                        mongo_db.orders.update_many(
                            {"createdAt": {"$gte": a, "$lte": b}},
                            {"$set": {"status": s_to}},
                        )

                    elif scenario_name == "orders_update_by_total_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)

                        mysql_cur.execute(
                            "UPDATE orders SET total_amount = total_amount + 1 "
                            "WHERE total_amount >= %s LIMIT %s",
                            (thr, args.target),
                        )

                        mongo_db.orders.update_many(
                            {"totalAmount": {"$gte": thr}},
                            {"$inc": {"totalAmount": 1}},
                        )

                    elif scenario_name == "users_update_by_age_nonindexed":
                        lo = rng.randint(18, 60)
                        hi = min(65, lo + rng.randint(1, 5))

                        mysql_cur.execute(
                            "UPDATE users SET age = age + 1 WHERE age BETWEEN %s AND %s LIMIT %s",
                            (lo, hi, args.target),
                        )

                        mongo_db.users.update_many(
                            {"age": {"$gte": lo, "$lte": hi}},
                            {"$inc": {"age": 1}},
                        )

                # measured runs
                for run_no in range(1, args.runs + 1):
                    if scenario_name == "orders_update_by_status_indexed":
                        s_from = rng.choice(statuses)
                        s_to = rng.choice([x for x in statuses if x != s_from])

                        with timer() as t:
                            mysql_cur.execute(
                                "UPDATE orders SET status=%s WHERE status=%s LIMIT %s",
                                (s_to, s_from, args.target),
                            )
                            mysql_modified = mysql_cur.rowcount
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", "", mysql_modified])

                        with timer() as t:
                            res = mongo_db.orders.update_many(
                                {"status": s_from},
                                {"$set": {"status": s_to}},
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", res.matched_count, res.modified_count])

                    elif scenario_name == "orders_update_by_date_indexed":
                        a, b = rand_date_window(60)
                        a_mysql = a.replace(tzinfo=None)
                        b_mysql = b.replace(tzinfo=None)
                        s_to = rng.choice(statuses)

                        with timer() as t:
                            mysql_cur.execute(
                                "UPDATE orders SET status=%s WHERE created_at BETWEEN %s AND %s LIMIT %s",
                                (s_to, a_mysql, b_mysql, args.target),
                            )
                            mysql_modified = mysql_cur.rowcount
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", "", mysql_modified])

                        with timer() as t:
                            res = mongo_db.orders.update_many(
                                {"createdAt": {"$gte": a, "$lte": b}},
                                {"$set": {"status": s_to}},
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", res.matched_count, res.modified_count])

                    elif scenario_name == "orders_update_by_total_nonindexed":
                        thr = round(rng.uniform(100.0, 5000.0), 2)

                        with timer() as t:
                            mysql_cur.execute(
                                "UPDATE orders SET total_amount = total_amount + 1 "
                                "WHERE total_amount >= %s LIMIT %s",
                                (thr, args.target),
                            )
                            mysql_modified = mysql_cur.rowcount
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", "", mysql_modified])

                        with timer() as t:
                            res = mongo_db.orders.update_many(
                                {"totalAmount": {"$gte": thr}},
                                {"$inc": {"totalAmount": 1}},
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", res.matched_count, res.modified_count])

                    elif scenario_name == "users_update_by_age_nonindexed":
                        lo = rng.randint(18, 60)
                        hi = min(65, lo + rng.randint(1, 5))

                        with timer() as t:
                            mysql_cur.execute(
                                "UPDATE users SET age = age + 1 WHERE age BETWEEN %s AND %s LIMIT %s",
                                (lo, hi, args.target),
                            )
                            mysql_modified = mysql_cur.rowcount
                        mysql_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mysql", scenario_name, kind, run_no, f"{t.seconds:.6f}", "", mysql_modified])

                        with timer() as t:
                            res = mongo_db.users.update_many(
                                {"age": {"$gte": lo, "$lte": hi}},
                                {"$inc": {"age": 1}},
                            )
                        mongo_times[scenario_name].append(t.seconds)
                        w.writerow([now_iso(), "mongo", scenario_name, kind, run_no, f"{t.seconds:.6f}", res.matched_count, res.modified_count])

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
