package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/** The read side of {@link InMemoryOutputFile}. */
public final class InMemoryInputFile implements InputFile {

    private final byte[] data;

    public InMemoryInputFile(byte[] data) {
        this.data = data.clone();
    }

    @Override
    public long getLength() {
        return data.length;
    }

    @Override
    public SeekableInputStream newStream() {
        return new InMemorySeekableInputStream(data);
    }

    private static final class InMemorySeekableInputStream extends SeekableInputStream {

        private final byte[] data;
        private int position;

        private InMemorySeekableInputStream(byte[] data) {
            this.data = data;
        }

        @Override
        public long getPos() {
            return position;
        }

        @Override
        public void seek(long newPosition) {
            if (newPosition < 0 || newPosition > data.length) {
                throw new IllegalArgumentException("seek out of range: " + newPosition);
            }
            position = (int) newPosition;
        }

        @Override
        public int read() {
            return position < data.length ? data[position++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) {
            if (length == 0) {
                return 0;
            }
            if (position >= data.length) {
                return -1;
            }
            int count = Math.min(length, data.length - position);
            System.arraycopy(data, position, buffer, offset, count);
            position += count;
            return count;
        }

        @Override
        public void readFully(byte[] buffer) throws IOException {
            readFully(buffer, 0, buffer.length);
        }

        @Override
        public void readFully(byte[] buffer, int offset, int length) throws IOException {
            if (data.length - position < length) {
                throw new EOFException("wanted " + length + " bytes at " + position
                        + ", file is " + data.length);
            }
            System.arraycopy(data, position, buffer, offset, length);
            position += length;
        }

        @Override
        public int read(ByteBuffer buffer) {
            if (position >= data.length) {
                return -1;
            }
            int count = Math.min(buffer.remaining(), data.length - position);
            buffer.put(data, position, count);
            position += count;
            return count;
        }

        @Override
        public void readFully(ByteBuffer buffer) throws IOException {
            int length = buffer.remaining();
            if (data.length - position < length) {
                throw new EOFException("wanted " + length + " bytes at " + position);
            }
            buffer.put(data, position, length);
            position += length;
        }
    }
}
