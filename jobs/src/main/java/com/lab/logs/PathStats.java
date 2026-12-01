package com.lab.logs;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * A custom Writable: the value type that travels from mappers, through the shuffle,
 * to reducers. Hadoop serializes it with write() and rebuilds it with readFields().
 *
 * toString() decides how it looks in the final text output (tab-separated, so Hive
 * can read the result as a table).
 */
public class PathStats implements Writable {
    private long hits;
    private long bytes;
    private long serverErrors;

    public PathStats() {
        // Hadoop needs a no-arg constructor to create instances before readFields().
    }

    public void set(long hits, long bytes, long serverErrors) {
        this.hits = hits;
        this.bytes = bytes;
        this.serverErrors = serverErrors;
    }

    public void add(PathStats other) {
        hits += other.hits;
        bytes += other.bytes;
        serverErrors += other.serverErrors;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(hits);
        out.writeLong(bytes);
        out.writeLong(serverErrors);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        hits = in.readLong();
        bytes = in.readLong();
        serverErrors = in.readLong();
    }

    @Override
    public String toString() {
        return hits + "\t" + bytes + "\t" + serverErrors;
    }
}
