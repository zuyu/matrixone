#!/usr/bin/env python3
"""Run the MatrixOne undirected self-loop benchmark. Requires PyMySQL and CREATE DATABASE.

MYSQL_HOST, MYSQL_TCP_PORT, MYSQL_USER, MYSQL_PWD configure the connection.
Example: MYSQL_PWD=111 python3 self_loop_bench.py > results.json
The direct self-loop join is the baseline. The candidate expands both directions
with UNION ALL and excludes self-loops in the reverse branch. Each uses named
and anonymous edge projections. A three-step fixture verifies the exact bag of
rows after adding one loop, a parallel loop, and a non-loop.

Inspired by https://www.puppygraph.com/benchmarks, compare on identical data
and parameters, warm up once, then rotate query order across three timed rounds.
Each dataset is reported separately. Vary edge count at fixed output size, then
vary loop count at fixed input size. Loop edges occupy the lowest primary keys.
Time covers execute through fetchall; fixture setup, EXPLAIN and result checks
are outside the timer. JSON includes SQL, plans, samples and per-case medians.

All SQL runs serially in a new database that is dropped on exit.
"""

import argparse
from collections import Counter
from contextlib import closing
import json
import os
from statistics import median
import time
import uuid

import pymysql


def queries():
    cases = {}
    for projection, columns in (("named", "v.vname, e.ename"), ("anonymous", "v.vname")):
        base = f"SELECT {columns} FROM loop_vertex v JOIN loop_edge e ON "
        forward = base + "v.id = e.src AND v.id = e.dst"
        reverse = base + "v.id = e.dst AND v.id = e.src WHERE e.src <> e.dst"
        cases[projection + "_direct"] = forward
        cases[projection + "_union"] = forward + " UNION ALL " + reverse
    return cases


def measure(cur, name, sql, expected):
    start = time.perf_counter_ns()
    cur.execute(sql)
    rows = cur.fetchall()
    elapsed = (time.perf_counter_ns() - start) / 1e6
    want = expected[name.split("_")[0]]
    actual = Counter(rows)
    if actual != want:
        raise ValueError(f"{name}: {len(rows)} rows, first missing "
                         f"{next(iter((want - actual).items()), None)}, first excess "
                         f"{next(iter((actual - want).items()), None)}")
    return elapsed


def oracle(named):
    return {"named": Counter(named), "anonymous": Counter((v,) for v, _ in named)}


def regression(cur, cases):
    cur.execute("INSERT INTO loop_vertex VALUES (1,'A'),(2,'B')")
    named = []
    for edge in ((1, 1, 1, "e1"), (2, 1, 1, "e2"), (3, 1, 2, "cross")):
        cur.execute("INSERT INTO loop_edge VALUES (%s,%s,%s,%s)", edge)
        if edge[1] == edge[2]:
            named.append(("A", edge[3]))
        for name, sql in cases.items():
            measure(cur, name, sql, oracle(named))


def run_case(cur, cases, vertices, edges, loops, rounds):
    # Consecutive pairs of loop edges share an endpoint; spread pairs around the ring.
    cur.execute("TRUNCATE TABLE loop_edge")
    cur.execute(f"""INSERT INTO loop_edge
        SELECT result, src, src, concat('e',cast(result AS CHAR))
        FROM (SELECT result, 1 + mod((result - 1) DIV 2,{vertices}) AS src
              FROM generate_series(1,{loops}) g) s""")
    if edges > loops:
        cur.execute(f"""INSERT INTO loop_edge
            SELECT result, 1 + mod(result,{vertices}), 1 + mod(result+1,{vertices}), 'cross'
            FROM generate_series({loops + 1},{edges}) g""")
    cur.execute("SELECT count(*), sum(CASE WHEN src=dst THEN 1 ELSE 0 END) FROM loop_edge")
    if tuple(map(int, cur.fetchone())) != (edges, loops):
        raise ValueError("edge fixture cardinality mismatch")
    expected = oracle([(f"v{1 + ((i-1)//2) % vertices}", f"e{i}") for i in range(1, loops+1)])
    results = {}
    for name, sql in cases.items():
        cur.execute("EXPLAIN " + sql)
        results[name] = {"plan": [row[0] for row in cur.fetchall()], "samples_ms": []}
    order = list(cases)
    for r in range(rounds + 1):
        for name in order:
            elapsed = measure(cur, name, cases[name], expected)
            if r:
                results[name]["samples_ms"].append(round(elapsed, 6))
        order = order[1:] + order[:1]
    for result in results.values():
        result["median_ms"] = median(result["samples_ms"])
    return {"vertices": vertices, "edges": edges, "verified_rows_per_query": loops, "results": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--vertices", type=int, default=1000)
    parser.add_argument("--case", action="append", metavar="EDGES:LOOPS",
                        help="repeat for each dataset; defaults: 10000:100, 100000:100, 1000000:100, 100000:10000")
    args = parser.parse_args()
    try:
        sizes = [tuple(map(int, s.split(":"))) for s in
                 (args.case or ["10000:100", "100000:100", "1000000:100", "100000:10000"])]
        if not all(0 < loops <= edges for edges, loops in sizes):
            raise ValueError()
    except ValueError:
        parser.error("each case requires EDGES:LOOPS with 0 < LOOPS <= EDGES")
    if args.rounds < 1 or args.vertices < 2:
        parser.error("rounds must be positive and vertices must be at least 2")
    cases = queries()
    with closing(pymysql.connect(host=os.getenv("MYSQL_HOST", "127.0.0.1"),
                                 port=int(os.getenv("MYSQL_TCP_PORT", "6001")),
                                 user=os.getenv("MYSQL_USER", "root"), password=os.getenv("MYSQL_PWD", ""),
                                 autocommit=True)) as conn, closing(conn.cursor()) as cur:
        cur.execute("SELECT git_version()")
        output = {"mo_version": cur.fetchone()[0], "warmup_rounds": 1,
                  "timed_rounds": args.rounds, "queries": cases, "datasets": []}
        db = "pgq_bench_" + uuid.uuid4().hex
        cur.execute(f"CREATE DATABASE {db}")
        try:
            cur.execute(f"USE {db}")
            cur.execute("CREATE TABLE loop_vertex (id BIGINT PRIMARY KEY, vname VARCHAR(32))")
            cur.execute("CREATE TABLE loop_edge (id BIGINT PRIMARY KEY, src BIGINT, dst BIGINT, ename VARCHAR(32))")
            regression(cur, cases)
            cur.execute("TRUNCATE TABLE loop_vertex")
            cur.execute(f"""INSERT INTO loop_vertex SELECT result, concat('v',cast(result AS CHAR))
                            FROM generate_series(1,{args.vertices}) g""")
            for edges, loops in sizes:
                output["datasets"].append(run_case(cur, cases, args.vertices, edges, loops, args.rounds))
        finally:
            cur.execute(f"DROP DATABASE {db}")
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
