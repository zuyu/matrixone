// Q1
MATCH p=(a)-[r]->()-[s]->(c)
WHERE id(a)='airport[12892]' AND id(c)='airport[12953]' AND r.Year=2020
  AND r.FlightDate=s.FlightDate AND r.CRSArrTime+100<=s.CRSDepTime
RETURN r.Month AS month, count(p) AS paths ORDER BY month;

// Q2
MATCH p=(a)-[r]->()-[s]->(c)
WHERE id(a)='airport[12892]' AND id(c)='airport[12953]' AND r.Year=2020
  AND r.FlightDate=s.FlightDate AND r.CRSArrTime+100<=s.CRSDepTime AND r.ArrTime>=s.DepTime
RETURN r.Month AS month, count(p) AS paths ORDER BY month;

// Q3: expose the airport business key for a portable result.
MATCH ()-[r]->(n)-[s]->()
WHERE r.FlightDate=date('2020-03-12') AND r.FlightDate=s.FlightDate
  AND r.Tail_Number IS NOT NULL AND r.Tail_Number<>'' AND r.Tail_Number=s.Tail_Number
  AND r.CRSArrTime<s.CRSDepTime
RETURN n.airport_id AS airport, count(DISTINCT r.Tail_Number) AS cnt ORDER BY cnt DESC LIMIT 10;

// Q4
MATCH ()-[r]->()-[s]->()-[t]->()
WHERE r.FlightDate=date('2020-03-12') AND r.FlightDate=s.FlightDate AND s.FlightDate=t.FlightDate
  AND r.Tail_Number IS NOT NULL AND r.Tail_Number<>'' AND r.Tail_Number=s.Tail_Number
  AND s.Tail_Number=t.Tail_Number AND r.CRSArrTime<s.CRSDepTime AND s.CRSArrTime<t.CRSDepTime
RETURN count(DISTINCT r.Tail_Number) AS cnt;
