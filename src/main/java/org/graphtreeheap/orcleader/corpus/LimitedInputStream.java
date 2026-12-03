package org.graphtreeheap.orcleader.corpus;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

/** An input stream that stops after a fixed number of bytes. */
final class LimitedInputStream extends FilterInputStream {

    private long remaining;
    private boolean limitReached;

    LimitedInputStream(InputStream in, long limit) {
        super(in);
        if (limit < 0) {
            throw new IllegalArgumentException("negative limit: " + limit);
        }
        this.remaining = limit;
    }

    boolean limitReached() {
        return limitReached;
    }

    @Override
    public int read() throws IOException {
        if (remaining == 0) {
            limitReached = true;
            return -1;
        }
        int value = in.read();
        if (value == -1) {
            remaining = 0;
            limitReached = true;
            return -1;
        }
        remaining--;
        return value;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        if (remaining == 0) {
            limitReached = true;
            return -1;
        }
        int toRead = (int) Math.min(length, remaining);
        int read = in.read(buffer, offset, toRead);
        if (read == -1) {
            remaining = 0;
            limitReached = true;
            return -1;
        }
        remaining -= read;
        return read;
    }

    @Override
    public long skip(long count) throws IOException {
        long skipped = in.skip(Math.min(count, remaining));
        remaining -= skipped;
        return skipped;
    }

    @Override
    public int available() throws IOException {
        return (int) Math.min(in.available(), remaining);
    }
}
