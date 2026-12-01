package com.lab.logs;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Random;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Writes synthetic web access logs straight into HDFS through the FileSystem API
 * (the same API the hdfs CLI uses). One day of traffic, skewed towards a few hot pages,
 * with ~0.1% garbage lines so the job's MALFORMED_LINES counter has something to count.
 *
 * Usage: hadoop jar lab-jobs.jar com.lab.logs.LogGenerator <hdfs dir> <files> <lines per file>
 * About 80 bytes per line: 4 files x 500000 lines ~ 160 MB = 12 blocks of 16 MB.
 */
public class LogGenerator extends Configured implements Tool {

    private static final String[] PATHS = {
        "/", "/products", "/products/42", "/static/app.js", "/static/logo.png",
        "/api/search?q=hadoop", "/cart", "/products/7", "/blog/hdfs-blocks", "/login",
        "/checkout", "/api/orders", "/blog/yarn-scheduling", "/about",
    };
    private static final DateTimeFormatter TS =
            DateTimeFormatter.ofPattern("dd/MMM/yyyy:HH:mm:ss Z", Locale.ENGLISH);
    private static final ZonedDateTime DAY_START =
            ZonedDateTime.of(2026, 11, 30, 0, 0, 0, 0, ZoneOffset.UTC);

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: LogGenerator <hdfs dir> <files> <lines per file>");
            return 2;
        }
        Path dir = new Path(args[0]);
        int files = Integer.parseInt(args[1]);
        long lines = Long.parseLong(args[2]);

        FileSystem fs = FileSystem.get(getConf());
        Random rnd = new Random(42);   // fixed seed: everyone gets the same data

        for (int f = 0; f < files; f++) {
            Path file = new Path(dir, String.format("access-%03d.log", f));
            try (BufferedWriter w = new BufferedWriter(
                    new OutputStreamWriter(fs.create(file, true), StandardCharsets.UTF_8))) {
                for (long i = 0; i < lines; i++) {
                    w.write(rnd.nextInt(1000) == 0 ? "### corrupted line " + i : line(rnd));
                    w.write('\n');
                }
            }
            FileStatus st = fs.getFileStatus(file);
            long blocks = (st.getLen() + st.getBlockSize() - 1) / st.getBlockSize();
            System.out.printf("%s  %,d bytes  block size %,d  -> %d blocks x %d replicas%n",
                    file, st.getLen(), st.getBlockSize(), blocks, st.getReplication());
        }
        return 0;
    }

    private static String line(Random rnd) {
        // Squaring a uniform number skews the pick towards the first (popular) paths.
        String path = PATHS[(int) (Math.pow(rnd.nextDouble(), 2) * PATHS.length)];
        boolean write = path.equals("/login") || path.equals("/checkout") || path.equals("/api/orders");
        String method = write && rnd.nextBoolean() ? "POST" : "GET";

        int status;
        int r = rnd.nextInt(100);
        if (path.equals("/checkout") && rnd.nextInt(10) == 0) status = 503;   // a flaky endpoint to find
        else if (r < 85) status = 200;
        else if (r < 90) status = 304;
        else if (r < 95) status = 404;
        else if (r < 98) status = 302;
        else status = 500;

        long bytes = status == 304 ? 0
                : path.startsWith("/static") ? 20_000 + rnd.nextInt(200_000)
                : 500 + rnd.nextInt(15_000);
        String ip = "10." + rnd.nextInt(4) + "." + rnd.nextInt(256) + "." + (1 + rnd.nextInt(254));
        ZonedDateTime ts = DAY_START.plusSeconds(rnd.nextInt(86_400));

        return ip + " - - [" + TS.format(ts) + "] \"" + method + " " + path + " HTTP/1.1\" "
                + status + " " + bytes;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new LogGenerator(), args));
    }
}
