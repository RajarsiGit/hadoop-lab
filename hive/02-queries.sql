-- Lab 4 queries. Run them one at a time in an interactive beeline session to see each
-- result, or all at once with:
--   docker compose exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /lab/hive/02-queries.sql
USE weblogs;

-- 1. The same report your Java job produced, as one SQL statement.
SELECT path,
       COUNT(*)                                    AS hits,
       SUM(bytes)                                  AS bytes,
       SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS server_errors
FROM access_logs_orc
GROUP BY path
ORDER BY hits DESC;

-- 2. Check: do Hive and MapReduce agree? Expect 0 rows.
SELECT h.path, h.hits AS hive_hits, m.hits AS mr_hits
FROM (SELECT path, COUNT(*) AS hits FROM access_logs_orc GROUP BY path) h
FULL OUTER JOIN path_stats_mr m ON h.path = m.path
WHERE h.hits IS NULL OR m.hits IS NULL OR h.hits <> m.hits;

-- 3. Which endpoint is flaky? Error rate per path.
SELECT path,
       ROUND(100.0 * SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) / COUNT(*), 2) AS error_pct
FROM access_logs_orc
GROUP BY path
ORDER BY error_pct DESC
LIMIT 5;

-- 4. Traffic per hour of the day.
SELECT hour(event_time) AS hr, COUNT(*) AS requests
FROM access_logs_orc
GROUP BY hour(event_time)
ORDER BY hr;

-- 5. The top 5 clients by bytes downloaded (a window function).
SELECT ip, total_bytes, rnk FROM (
  SELECT ip, SUM(bytes) AS total_bytes,
         RANK() OVER (ORDER BY SUM(bytes) DESC) AS rnk
  FROM access_logs_orc
  GROUP BY ip
) t
WHERE rnk <= 5;

-- 6. How Hive plans a query (stages, operators, statistics).
EXPLAIN SELECT path, COUNT(*) FROM access_logs_orc GROUP BY path;
