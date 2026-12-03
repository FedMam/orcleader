package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Objects;

/**
 * An {@link OutputFile} that keeps the written bytes in memory and counts them.
 *
 * <p>Parquet measurement deliberately never touches the filesystem: the byte
 * count comes from the stream itself, so page cache, sparse files, and
 * filesystem block rounding cannot pollute the matrix.
 */
public final class InMemoryOutputFile implements OutputFile {

    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

    @Override
    public PositionOutputStream create(long blockSizeHint) {
        return new InMemoryPositionOutputStream(buffer);
    }

    @Override
    public PositionOutputStream createOrOverwrite(long blockSizeHint) {
        buffer.reset();
        return new InMemoryPositionOutputStream(buffer);
    }

    @Override
    public boolean supportsBlockSize() {
        return false;
    }

    @Override
    public long defaultBlockSize() {
        return 0;
    }

    public byte[] toByteArray() {
        return buffer.toByteArray();
    }

    public int size() {
        return buffer.size();
    }

    private static final class InMemoryPositionOutputStream extends PositionOutputStream {

        private final ByteArrayOutputStream buffer;
        private long position;

        private InMemoryPositionOutputStream(ByteArrayOutputStream buffer) {
            this.buffer = Objects.requireNonNull(buffer, "buffer");
        }

        @Override
        public long getPos() {
            return position;
        }

        @Override
        public void write(int value) {
            buffer.write(value);
            position++;
        }

        @Override
        public void write(byte[] data, int offset, int length) {
            buffer.write(data, offset, length);
            position += length;
        }

        @Override
        public void flush() {
            // nothing to flush
        }

        @Override
        public void close() throws IOException {
            buffer.close();
        }
    }
}
