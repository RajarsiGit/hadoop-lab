# Hadoop Lab

A small Hadoop 3.4 cluster on your laptop with Docker Compose. You work through four labs:
HDFS blocks and replication, word count, a custom MapReduce job in Java, and Hive on top.

```
                 ┌──────────────┐        ┌──────────────────┐
                 │  namenode    │        │ resourcemanager  │
                 │ HDFS metadata│        │ YARN scheduler   │
                 │  :9870 UI    │        │  :8088 UI        │
                 └──────┬───────┘        └────────┬─────────┘
           block reports│ heartbeats    containers│ heartbeats
        ┌───────────────┼───────────────┬─────────┴────────┐
 ┌──────┴──────┐ ┌──────┴──────┐ ┌──────┴──────┐   ┌───────┴───────┐
 │  worker1    │ │  worker2    │ │  worker3    │   │ historyserver │
 │ DataNode    │ │ DataNode    │ │ DataNode    │   │  :19888 UI    │
 │ NodeManager │ │ NodeManager │ │ NodeManager │   └───────────────┘
 │ 2 GB/2 vcore│ │ 2 GB/2 vcore│ │ 2 GB/2 vcore│   ┌───────────────┐
 └─────────────┘ └─────────────┘ └─────────────┘   │ hive (profile)│
                                                   │ HiveServer2   │
                                                   │ :10000 :10002 │
                                                   └───────────────┘
```

Each worker runs a DataNode (storage) **and** a NodeManager (compute), like a real
Hadoop node. That is what makes data-local scheduling possible.

| Setting (in `config/`)        | Lab value | Default | Why                                       |
|-------------------------------|-----------|---------|-------------------------------------------|
| `dfs.blocksize`               | 16 MB     | 128 MB  | Small files still span several blocks     |
| `dfs.replication`             | 2         | 3       | Leaves a spare node for re-replication    |
| `dfs.namenode.heartbeat.recheck-interval` | 30 s | 5 min | Dead-node detection in ~90 s, not ~10 min |
| `dfs.permissions.enabled`     | false     | true    | No permission errors between users        |
| NodeManager memory / vcores   | 2 GB / 2  | 8 GB / 8 | Fits a laptop                            |
| Map / reduce / AM container   | 512 MB    | 1 GB    | ~12 containers fit in the cluster         |

## Prerequisites

- Docker Desktop with about 6 GB of memory for Docker (8 GB if you also run Hive)
- Nothing else. The Java job is built inside a Maven container.

The examples use PowerShell. In Git Bash, set `export MSYS_NO_PATHCONV=1` first, so Git
Bash leaves HDFS paths like `/data/logs` alone.

## Start and stop

```powershell
docker compose up -d                    # Hadoop only (Labs 1-3)
docker compose --profile hive up -d     # Hadoop + Hive (Lab 4)

docker compose ps
docker compose stop                     # pause; HDFS data is kept
docker compose --profile hive down      # remove containers; HDFS data is wiped
```

Web UIs:

| UI                 | URL                      |
|--------------------|--------------------------|
| NameNode (HDFS)    | http://localhost:9870    |
| ResourceManager    | http://localhost:8088    |
| NodeManagers       | http://localhost:8042 / 8043 / 8044 |
| JobHistory         | http://localhost:19888   |
| HiveServer2        | http://localhost:10002   |

Links inside the UIs point to container names such as `worker1:8042`, and your browser
can't resolve those. Use the localhost ports above instead.

Most commands run inside the NameNode container. You can open a shell there:

```powershell
docker compose exec namenode bash
```

The project folder is mounted at `/lab` in every container, so the jar and the data
files are already there.

---

## Lab 0: Check the cluster is healthy

```powershell
docker compose exec namenode hdfs dfsadmin -report   # expect "Live datanodes (3)"
docker compose exec namenode yarn node -list         # expect 3 RUNNING nodes
```

## Lab 1: HDFS blocks and replication

Build the lab jar, then write about 160 MB of synthetic web logs into HDFS:

```powershell
.\scripts\build-jobs.ps1
docker compose exec namenode hadoop jar /lab/jobs/target/lab-jobs.jar com.lab.logs.LogGenerator /data/logs 4 500000
```

```
/data/logs/access-000.log  39,786,394 bytes  block size 16,777,216  -> 3 blocks x 2 replicas
...
```

**Look at the blocks.** Each file has 3 blocks, each block is on 2 of the 3 DataNodes,
and the last block is smaller (HDFS doesn't pad blocks):

```powershell
docker compose exec namenode hdfs fsck /data/logs/access-000.log -files -blocks -locations
```

You can also open http://localhost:9870, choose **Utilities → Browse the file system**,
and click a file to see each block and its replica locations.

**Kill a node and watch HDFS heal.**

```powershell
docker compose stop worker3
# repeat this every ~20 s:
docker compose exec namenode hdfs fsck / | Select-String "Under-replicated|Status"
```

At first nothing happens, because the NameNode is still waiting for heartbeats. After
about 90 s it marks worker3 dead (on the NameNode UI, see **Datanodes**). The blocks that
had a copy on worker3 show as under-replicated, and within about 20 s HDFS copies them
onto the two remaining nodes until all blocks are back to 2 replicas.

```powershell
docker compose start worker3   # it rejoins; extra replicas get trimmed
```

Try it yourself:
- `hdfs dfs -setrep -w 3 /data/logs/access-000.log`: request 3 copies of one file.
- `hdfs dfs -D dfs.blocksize=1m -put /lab/data/books/sample.txt /tmp/`: set the block size per file.
- With replication 2, stop two workers. Which blocks become missing?

## Lab 2: Word count

Run the word count job that ships with Hadoop:

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /data/books
docker compose exec namenode hdfs dfs -put /lab/data/books/sample.txt /data/books/
docker compose exec namenode bash -c 'hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar wordcount /data/books /output/wordcount'
docker compose exec namenode bash -c 'hdfs dfs -cat /output/wordcount/part-r-00000 | sort -k2 -nr | head'
```

While a job runs, open http://localhost:8088. Here is how YARN runs the job:

1. The client uploads the jar and the job's input splits to HDFS, then asks the
   ResourceManager to run the job.
2. The ResourceManager starts one container for the job's **ApplicationMaster** on one of
   the NodeManagers.
3. The ApplicationMaster asks for one container per map task. It requests the node that
   holds each split's block, so the task reads its data locally.
4. Then it asks for the reduce containers. The shuffle sorts the map output by key and
   sends it to the reducers, and the reducers write `part-r-NNNNN` files to HDFS.

In the job output, look for `Launched map tasks`, `Data-local map tasks` and the
`File System Counters`. Finished jobs stay at http://localhost:19888.

Re-running a job fails if the output directory exists. Delete it first:
`hdfs dfs -rm -r /output/wordcount`.

For more input, download a book from Project Gutenberg into `data/books/`, upload it,
and run the job again.

## Lab 3: A custom MapReduce job in Java

The code is in `jobs/src/main/java/com/lab/logs/`:

| File | What it shows |
|------|---------------|
| `LogGenerator.java` | Writing to HDFS with the `FileSystem` API (you used it in Lab 1) |
| `LogAnalytics.java` | Mapper (regex parsing), Reducer, **Combiner**, **custom counters**, `ToolRunner` for `-D` options |
| `PathStats.java`    | A **custom `Writable`** (hits, bytes, 5xx count) that goes through the shuffle |

For each URL, the job counts hits, total bytes and server errors:

```powershell
.\scripts\build-jobs.ps1     # rebuild after every code change
docker compose exec namenode hadoop jar /lab/jobs/target/lab-jobs.jar com.lab.logs.LogAnalytics -D mapreduce.job.reduces=3 /data/logs /output/path-stats
docker compose exec namenode bash -c 'hdfs dfs -cat /output/path-stats/part-* | sort -k2 -nr'
```

Here are the results of a test run, with what to look for:

```
Launched map tasks=12            # 4 files x 3 blocks = 12 input splits = 12 map tasks
Data-local map tasks=12          # every map task ran on a node that holds its block
Launched reduce tasks=3          # from -D mapreduce.job.reduces=3, giving 3 part-r-* files
Map output records=1998035
Combine output records=168       # the combiner reduced 2M records to 168 before the shuffle
MALFORMED_LINES=1965             # custom counter: lines that didn't parse
SERVER_ERRORS=47947
```

Try it yourself:
- Remove `job.setCombinerClass(...)`, rebuild, and run again. Compare `Reduce shuffle bytes`.
- Run with `-D mapreduce.job.reduces=1` and with `=6`. How does the number of output files change?
- Run with `-D mapreduce.input.fileinputformat.split.minsize=67108864`. You get fewer, bigger
  splits, so fewer map tasks.
- Generate 4× more data and watch containers queue up in the ResourceManager UI when
  the cluster's 6 GB is full.
- Add a `Partitioner` that sends all `/api/*` paths to reducer 0.
- See the task logs with `yarn logs -applicationId <application_...>`.

## Lab 4: Hive on top

Start HiveServer2. It takes about 30 s to accept connections:

```powershell
docker compose --profile hive up -d
docker compose exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /lab/hive/01-tables.sql
docker compose exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /lab/hive/02-queries.sql
```

Or open an interactive session and paste queries from `hive/02-queries.sql`:

```powershell
docker compose exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive
```

`01-tables.sql` creates three tables:

- `access_logs` is an **external** table over the raw files in `/data/logs`. A
  `RegexSerDe` parses each line when it is read ("schema on read"). The files are not
  copied or changed.
- `path_stats_mr` is an external table over your MapReduce output in `/output/path-stats`.
- `access_logs_orc` is a **managed** table in columnar ORC format. Hive writes and owns it
  in HDFS:

  ```powershell
  docker compose exec namenode hdfs dfs -ls -R /user/hive/warehouse
  ```
  In the test run, the 160 MB of text logs took about 24 MB as ORC.

`02-queries.sql` contains these queries:

- the same per-path report as the Java job, in one `GROUP BY`
- a check that Hive and MapReduce give the same numbers (expect 0 rows)
- the error rate per endpoint (`/checkout` is the flaky one, at ~12%)
- traffic per hour, and the top clients by bytes (a window function)
- `EXPLAIN` to see the query plan

> **How Hive runs here:** this Hive 4 image uses the **Tez** engine in *local mode*, so the
> queries run inside the HiveServer2 container instead of as YARN applications. Your
> table data and Hive's scratch files still live in HDFS. In production, Tez runs on YARN
> and Hive queries show up in the ResourceManager UI like MapReduce jobs. The metastore
> uses an embedded Derby database inside the Hive container, so the table definitions are
> lost if that container is recreated. Run `01-tables.sql` again to restore them.

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Name node is in safe mode` | Wait about 30 s after startup, or run `hdfs dfsadmin -safemode leave` |
| `Output directory ... already exists` | `hdfs dfs -rm -r <output dir>` |
| Job stuck at `map 0% reduce 0%` | Check `yarn node -list`. Docker may need more memory |
| beeline: `Connection refused` | HiveServer2 is still starting. Run `docker compose logs -f hive` |
| `[WARN] Failed to create directory: /home/hive/.beeline` | Harmless |
| Hive can't see the logs | Run Lab 1 (LogGenerator) and Lab 3 before `01-tables.sql` |
| Anything else | `docker compose logs <service>`. Daemon logs are in `/tmp/hadoop-logs` in each container |

Start over from scratch: `docker compose --profile hive down` and then `docker compose up -d`.

## Layout

```
docker-compose.yml        cluster definition
config/*.xml              core, hdfs, yarn, mapred settings (mounted into every node)
jobs/                     Maven project: LogGenerator, LogAnalytics, PathStats
scripts/build-jobs.ps1    builds jobs/target/lab-jobs.jar in a Maven container (.sh for bash)
data/books/sample.txt     word count input
hive/*.sql                Lab 4 table definitions and queries
```
