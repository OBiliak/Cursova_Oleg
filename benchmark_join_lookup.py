import argparse
import csv
import random
import time
from datetime import datetime, timedelta, timezone

import mysql.connector
from pymongo import MongoClient


# MySQL schema (твоя MySQL структура з DESCRIBE)
MYSQL_USERS_TABLE = "users"
MYSQL_ORDERS_TABLE = "orders"


def build_mysql_query(days: int, limit: int) -> str:
    # Еквівалентно Mongo: paid + cutoff + group by user + join users + top 50
    return f"""
    SELECT
      u.id AS userId,
      u.full_name AS fullName,
      SUM(o.total_amount) AS total_paid,
      COUNT(*) AS orders_cnt
    FROM {MYSQL_ORDERS_TABLE} o
    JOIN {MYSQL_USERS_TABLE} u ON u.id = o.user_id
    WHERE o.status = 'paid'
      AND o.created_at >= (NOW() - INTERVAL {days} DAY)
    GROUP BY u.id, u.full_name
    ORDER BY total_paid DESC
    LIMIT {limit};
    """.strip()


def build_mongo_pipeline(cutoff_dt: datetime, limit: int):
    # Еквівалентно MySQL: paid + cutoff + group by userId + join users по _id + top 50
    return [
        {"$match": {"status": "paid", "createdAt": {"$gte": cutoff_dt}}},
        {"$group": {"_id": "$userId", "total_paid": {"$sum": "$totalAmount"}, "orders_cnt": {"$sum": 1}}},
        {"$sort": {"total_paid": -1}},
        {"$limit": limit},
        {"$lookup": {"from": "users", "localField": "_id", "foreignField": "_id", "as": "user"}},
        {"$unwind": "$user"},
        {"$project": {"_id": 0, "userId": "$_id", "fullName": "$user.fullName", "total_paid": 1, "orders_cnt": 1}},
    ]


def run_mysql_once(mysql_cfg: dict, days: int, limit: int) -> tuple[float, int]:
    q = build_mysql_query(days, limit)
    t0 = time.perf_counter()
    conn = mysql.connector.connect(**mysql_cfg)
    try:
        cur = conn.cursor()
        cur.execute(q)
        rows = cur.fetchall()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return elapsed_ms, len(rows)
    finally:
        conn.close()


def run_mongo_once(mongo_uri: str, mongo_db: str, days: int, limit: int) -> tuple[float, int]:
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=days)
    t0 = time.perf_counter()
    client = MongoClient(mongo_uri)
    try:
        db = client[mongo_db]
        res = list(db["orders"].aggregate(build_mongo_pipeline(cutoff_dt, limit), allowDiskUse=True))
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return elapsed_ms, len(res)
    finally:
        client.close()


def main():
    ap = argparse.ArgumentParser()

    # Твій формат аргументів (як у твоїх скриптах)
    ap.add_argument("--mysql-host", default="localhost")
    ap.add_argument("--mysql-port", type=int, default=3306)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-password", default="065981ad")
    ap.add_argument("--mysql-db", default="perf_compare")

    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    ap.add_argument("--mongo-db", default="perf_compare")

    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--warmup", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--log-file", default="join_lookup_timings.csv")

    # потрібні саме для цього тесту
    ap.add_argument("--days", type=int, default=350)
    ap.add_argument("--limit", type=int, default=50)

    args = ap.parse_args()
    random.seed(args.seed)

    mysql_cfg = {
        "host": args.mysql_host,
        "port": args.mysql_port,
        "user": args.mysql_user,
        "password": args.mysql_password,
        "database": args.mysql_db,
    }

    # warmup (не логувати)
    for _ in range(args.warmup):
        try:
            run_mysql_once(mysql_cfg, args.days, args.limit)
        except Exception:
            pass
        try:
            run_mongo_once(args.mongo_uri, args.mongo_db, args.days, args.limit)
        except Exception:
            pass

    # лог
    fieldnames = ["run_idx", "db", "days", "status", "limit", "elapsed_ms", "rows", "ok"]
    out_rows = []

    for run_idx in range(1, args.runs + 1):
        # MySQL
        ms, rows = run_mysql_once(mysql_cfg, args.days, args.limit)
        out_rows.append({
            "run_idx": run_idx,
            "db": "mysql",
            "days": args.days,
            "status": "paid",
            "limit": args.limit,
            "elapsed_ms": round(ms, 3),
            "rows": rows,
            "ok": int(rows == args.limit),
        })

        # Mongo
        ms, rows = run_mongo_once(args.mongo_uri, args.mongo_db, args.days, args.limit)
        out_rows.append({
            "run_idx": run_idx,
            "db": "mongo",
            "days": args.days,
            "status": "paid",
            "limit": args.limit,
            "elapsed_ms": round(ms, 3),
            "rows": rows,
            "ok": int(rows == args.limit),
        })

    with open(args.log_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(out_rows)

    mysql_ok = sum(1 for r in out_rows if r["db"] == "mysql" and r["ok"] == 1)
    mongo_ok = sum(1 for r in out_rows if r["db"] == "mongo" and r["ok"] == 1)

    print(f"Saved: {args.log_file}")
    print(f"MySQL ok: {mysql_ok}/{args.runs}")
    print(f"Mongo ok: {mongo_ok}/{args.runs}")
    if mysql_ok != args.runs or mongo_ok != args.runs:
        print("WARNING: rows != limit. Підбери --days так, щоб ОБИДВІ БД завжди повертали 50 рядків.")


if __name__ == "__main__":
    main()
