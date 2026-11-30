-- Fixed correctness parameters: year 2020 and date 2020-03-12.
-- Q1
SELECT MONTH(a.FlightDate), COUNT(*)
FROM flight a JOIN flight b ON a.dst=b.src AND a.FlightDate=b.FlightDate AND a.id<>b.id
WHERE a.src=12892 AND b.dst=12953 AND YEAR(a.FlightDate)=2020
  AND a.CRSArrTime+100<=b.CRSDepTime
GROUP BY MONTH(a.FlightDate) ORDER BY MONTH(a.FlightDate);

-- Q2
SELECT MONTH(a.FlightDate), COUNT(*)
FROM flight a JOIN flight b ON a.dst=b.src AND a.FlightDate=b.FlightDate AND a.id<>b.id
WHERE a.src=12892 AND b.dst=12953 AND YEAR(a.FlightDate)=2020
  AND a.CRSArrTime+100<=b.CRSDepTime AND a.ArrTime>=b.DepTime
GROUP BY MONTH(a.FlightDate) ORDER BY MONTH(a.FlightDate);

-- Q3
SELECT a.dst, COUNT(DISTINCT a.Tail_Number) AS cnt
FROM flight a JOIN flight b ON a.dst=b.src AND a.FlightDate=b.FlightDate AND a.id<>b.id
WHERE a.FlightDate='2020-03-12' AND a.Tail_Number=b.Tail_Number
  AND a.Tail_Number<>'' AND a.CRSArrTime<b.CRSDepTime
GROUP BY a.dst ORDER BY cnt DESC LIMIT 10;

-- Q4
SELECT COUNT(DISTINCT a.Tail_Number)
FROM flight a
JOIN flight b ON a.dst=b.src AND a.FlightDate=b.FlightDate AND a.id<>b.id
JOIN flight c ON b.dst=c.src AND b.FlightDate=c.FlightDate AND b.id<>c.id AND a.id<>c.id
WHERE a.FlightDate='2020-03-12' AND a.Tail_Number=b.Tail_Number AND b.Tail_Number=c.Tail_Number
  AND a.Tail_Number<>'' AND a.CRSArrTime<b.CRSDepTime AND b.CRSArrTime<c.CRSDepTime;
