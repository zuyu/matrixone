#!/usr/bin/env bash
# Populate disposable ClickHouse and an empty PuppyGraph. Both containers must
# share a network on which ClickHouse is reachable as "ch".
set -euo pipefail
cd "$(dirname "$0")"
: "${CH_URL:?Set ClickHouse HTTP URL}" "${PG_URL:?Set PuppyGraph HTTP URL}"
: "${CH_PASSWORD:?Set password for fixture user}" "${PUPPYGRAPH_PASSWORD:?Set PuppyGraph password}"
ch() { curl --fail-with-body -sS -u "fixture:$CH_PASSWORD" "$CH_URL/" --data-binary "$1"; }
pg=(curl --fail-with-body -sS -u "puppygraph:$PUPPYGRAPH_PASSWORD")
"${pg[@]}" "$PG_URL/schemajson" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin)=={} else "PuppyGraph fixture needs an empty graph")'
ch 'CREATE DATABASE ontime_small'
ch 'CREATE TABLE ontime_small.flight (id Int32, src Int32, dst Int32, FlightDate Date,
    Tail_Number Nullable(String), CRSDepTime Int32, CRSArrTime Int32, DepTime Int32, ArrTime Int32,
    Year Int16 MATERIALIZED toYear(FlightDate), Month Int8 MATERIALIZED toMonth(FlightDate))
    ENGINE=MergeTree ORDER BY id'
curl --fail-with-body -sS -u "fixture:$CH_PASSWORD" "$CH_URL/" \
    --url-query 'query=INSERT INTO ontime_small.flight FORMAT CSVWithNames' --data-binary @ontime_small.csv
ch 'CREATE TABLE ontime_small.airport ENGINE=MergeTree ORDER BY airport_id AS
    SELECT DISTINCT airport_id FROM (SELECT src AS airport_id FROM ontime_small.flight
    UNION ALL SELECT dst AS airport_id FROM ontime_small.flight)'
python3 - <<'PY' | "${pg[@]}" -H 'Content-Type: application/json' --data-binary @- "$PG_URL/schema"
import json
import os

def fields(spec):
    return [dict(name=k, type=v) for k, v in spec.items()]

def source(table, names):
    mapped = [dict(sourceFieldName=n, targetFieldName=n) for n in names]
    return dict(externalDataSource=dict(enabled=True, catalog="ch", schema="ontime_small",
                                        table=table, mappedField=mapped))

attrs = dict(FlightDate="DATE", Year="SHORT", Month="BYTE", Tail_Number="STRING",
             CRSArrTime="INT", CRSDepTime="INT", ArrTime="INT", DepTime="INT")
airport = fields(dict(airport_id="INT"))
print(json.dumps(dict(
    catalog=[dict(name="ch", type="clickhouse", jdbc=dict(username="fixture",
                  password=os.environ["CH_PASSWORD"], jdbcUri="jdbc:ch://ch:8123"))],
    node=[dict(label="airport", dataSourceGroup=source("airport", ["airport_id"]),
               id=airport, attribute=airport)],
    edge=[dict(label="flight", fromNodeLabel="airport", toNodeLabel="airport",
               dataSourceGroup=source("flight", ["id", "src", "dst", *attrs]),
               id=fields(dict(id="INT")), fromKey=fields(dict(src="INT")),
               toKey=fields(dict(dst="INT")), attribute=fields(attrs))])))
PY
