package com.lab.logs;

import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Custom MapReduce job: per-URL traffic report from web access logs.
 *
 *   input line : 10.0.3.7 - - [30/Nov/2026:13:55:36 +0000] "GET /products/42 HTTP/1.1" 200 5123
 *   output line: /products/42 <TAB> hits <TAB> bytes <TAB> 5xx-errors
 *
 * Usage (ToolRunner lets you pass -D options before the paths):
 *   hadoop jar lab-jobs.jar com.lab.logs.LogAnalytics [-D mapreduce.job.reduces=3] <in> <out>
 */
public class LogAnalytics extends Configured implements Tool {

    /** Custom counters, shown in the job output and in the JobHistory UI. */
    public enum LogCounters { MALFORMED_LINES, SERVER_ERRORS }

    // Common Log Format: ip ident user [timestamp] "METHOD path PROTOCOL" status bytes
    static final Pattern CLF = Pattern.compile(
            "^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] \"(\\S+) (\\S+) \\S+\" (\\d{3}) (\\d+|-)$");

    /** Map: one log line in, (path, stats for that one request) out. */
    public static class ParseMapper extends Mapper<LongWritable, Text, Text, PathStats> {
        // Reused across calls: allocating per record is the classic MapReduce slowdown.
        private final Text path = new Text();
        private final PathStats stats = new PathStats();

        @Override
        protected void map(LongWritable offset, Text line, Context ctx)
                throws IOException, InterruptedException {
            Matcher m = CLF.matcher(line.toString());
            if (!m.matches()) {
                ctx.getCounter(LogCounters.MALFORMED_LINES).increment(1);
                return;
            }
            String url = m.group(4);
            int q = url.indexOf('?');
            path.set(q >= 0 ? url.substring(0, q) : url);   // group "/api/search?q=x" under "/api/search"

            int status = Integer.parseInt(m.group(5));
            long bytes = "-".equals(m.group(6)) ? 0 : Long.parseLong(m.group(6));
            boolean serverError = status >= 500;
            if (serverError) {
                ctx.getCounter(LogCounters.SERVER_ERRORS).increment(1);
            }
            stats.set(1, bytes, serverError ? 1 : 0);
            ctx.write(path, stats);
        }
    }

    /**
     * Reduce: sum all stats for one path. Summing is associative and commutative, so the
     * same class also works as a Combiner (a mini-reduce on each mapper's output before
     * the shuffle). Compare "Map output records" with "Combine output records" in the counters.
     */
    public static class SumReducer extends Reducer<Text, PathStats, Text, PathStats> {
        private final PathStats total = new PathStats();

        @Override
        protected void reduce(Text path, Iterable<PathStats> values, Context ctx)
                throws IOException, InterruptedException {
            total.set(0, 0, 0);
            for (PathStats v : values) {   // Hadoop reuses the same object for v: copy, don't keep it
                total.add(v);
            }
            ctx.write(path, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: LogAnalytics [-D key=value ...] <input path> <output path>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "log-analytics");
        job.setJarByClass(LogAnalytics.class);

        job.setMapperClass(ParseMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(PathStats.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(PathStats.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));   // must not exist yet

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new LogAnalytics(), args));
    }
}
