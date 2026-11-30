#!/usr/bin/env python3
"""Verify Q1-Q4 on the bundled fixture. Requires PyMySQL; --bolt also needs neo4j.

Uses the same MYSQL_* connection settings as self_loop_bench.py.
--bolt reads an existing PuppyGraph graph mapped to this fixture.
"""
import argparse
from collections import Counter
from contextlib import closing
import csv
import os
from pathlib import Path
import uuid

import pymysql

HERE = Path(__file__).resolve().parent
# Two parallel inbound flights reach 200; only the first satisfies Q2.
# Both continue via 12953 with tail T. Each transfer airport counts T once.
EXPECTED = [[(3, 2)], [(3, 1)], [(200, 1), (12953, 1)], [(1,)]]


def data():
    with (HERE / "ontime_small.csv").open(newline="") as f:
        return [tuple(None if value == r"\N" else value for value in row.values())
                for row in csv.DictReader(f)]


def verify(engine, suffix, execute):
    lines = (HERE / f"ontime_small.{suffix}").read_text().splitlines()
    text = "\n".join(line for line in lines if not line.startswith(("--", "//")))
    queries = [s.strip() for s in text.split(";") if s.strip()]
    if len(queries) != len(EXPECTED):
        raise ValueError("expected four queries")
    failures = []
    for i, (query, want) in enumerate(zip(queries, EXPECTED), 1):
        actual = [tuple(row) for row in execute(query)]
        print(f"{engine} Q{i}: {actual}", flush=True)
        if Counter(actual) != Counter(want):
            failures.append(f"Q{i}: expected {want}, got {actual}")
    if failures:
        raise ValueError("\n".join(failures))


def check_loops(engine, execute, cypher=False):
    # Vertex 700 has one loop. Vertex 800 has two parallel loops plus an outgoing edge.
    failures = []
    for airport, tails in [(700, ["R"]), (800, ["L1", "L2"])]:
        if cypher:
            query = (f"MATCH (a:airport)-[r:flight]->(a) WHERE a.airport_id={airport} "
                     "RETURN a.airport_id, r.Tail_Number")
            directed = Counter(tuple(row) for row in execute(query))
            if directed != Counter((airport, tail) for tail in tails):
                raise ValueError(f"{engine} directed loop control {airport}: {directed}")
            print(f"{engine} directed {airport}: {list(directed.elements())}")
        for named in (True, False):
            if cypher:
                edge = "[r:flight]" if named else "[:flight]"
                columns = "a.airport_id, r.Tail_Number" if named else "a.airport_id"
                query = (f"MATCH (a:airport)-{edge}-(a) WHERE a.airport_id={airport} "
                         f"RETURN {columns}")
            else:
                columns = "src, Tail_Number" if named else "src"
                query = (f"SELECT {columns} FROM flight WHERE src={airport} AND dst={airport} "
                         f"UNION ALL SELECT {columns} FROM flight "
                         f"WHERE dst={airport} AND src={airport} AND dst<>src")
            actual = Counter(tuple(row) for row in execute(query))
            want = Counter((airport, tail) if named else (airport,) for tail in tails)
            if actual != want:
                failures.append(f"{engine} loop {airport} named={named}: expected {want}, got {actual}")
            print(f"{engine} loop {airport} named={named}: {list(actual.elements())}")
    if failures:
        raise ValueError("\n".join(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bolt", help="also check the fixture via this Bolt URI")
    args = parser.parse_args()
    with closing(pymysql.connect(host=os.getenv("MYSQL_HOST", "127.0.0.1"),
                                 port=int(os.getenv("MYSQL_TCP_PORT", 6001)),
                                 user=os.getenv("MYSQL_USER", "root"), password=os.getenv("MYSQL_PWD", ""),
                                 autocommit=True)) as conn, closing(conn.cursor()) as cur:
        db = "pgq_small_" + uuid.uuid4().hex
        cur.execute(f"CREATE DATABASE {db}")
        try:
            cur.execute(f"USE {db}")
            cur.execute("""CREATE TABLE flight (id INT PRIMARY KEY, src INT, dst INT, FlightDate DATE,
                        Tail_Number VARCHAR(16), CRSDepTime INT, CRSArrTime INT, DepTime INT, ArrTime INT)""")
            cur.executemany("INSERT INTO flight VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", data())

            def select(sql):
                cur.execute(sql)
                return cur.fetchall()

            verify("MatrixOne", "sql", select)
            check_loops("MatrixOne", select)
        finally:
            cur.execute(f"DROP DATABASE {db}")

    if args.bolt:
        from neo4j import GraphDatabase
        auth = (os.getenv("PUPPYGRAPH_USER", "puppygraph"), os.environ["PUPPYGRAPH_PASSWORD"])
        with GraphDatabase.driver(args.bolt, auth=auth) as driver, driver.session() as session:
            def match(query):
                return session.run(query).values()

            verify("PuppyGraph", "cypher", match)
            check_loops("PuppyGraph", match, cypher=True)


if __name__ == "__main__":
    main()
