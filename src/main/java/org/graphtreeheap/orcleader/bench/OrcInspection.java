package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.orc.impl.RecordReaderImpl;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Physical accounting uses stored lengths, including compressed stripe footers and the complete tail. */
public record OrcInspection(long bytes, long rows, long stripes, long dataBytes, long indexBytes,
                            long stripeFooterBytes, long tailBytes, List<List<String>> encodings) {
    public static void checkTail(Path file) throws IOException {
        try (var input = java.nio.channels.FileChannel.open(file, StandardOpenOption.READ)) {
            long length = input.size();
            if (length < 4) throw new IOException("truncated ORC file");
            var last = java.nio.ByteBuffer.allocate(1); input.read(last, length - 1);
            int size = Byte.toUnsignedInt(last.array()[0]);
            if (size < 1 || size + 4L > length) throw new IOException("invalid ORC postscript length");
            var buffer = java.nio.ByteBuffer.allocate(size); long position = length - size - 1;
            while (buffer.hasRemaining()) { int n = input.read(buffer, position + buffer.position()); if (n < 0) throw new IOException("truncated ORC postscript"); }
            var ps = OrcProto.PostScript.parseFrom(buffer.array());
            long tail = Math.addExact(Math.addExact(ps.getFooterLength(), ps.getMetadataLength()), ps.getStripeStatisticsLength());
            if (ps.getFooterLength() < 0 || ps.getMetadataLength() < 0 || ps.getStripeStatisticsLength() < 0
                    || tail > 64L << 20 || tail > length - size - 4L) throw new IOException("ORC tail exceeds size limit");
        } catch (ArithmeticException e) { throw new IOException("ORC tail size overflow", e); }
    }
    public static OrcInspection read(Path file, long maxStripeBytes, int maxColumnChunks) throws IOException {
        checkTail(file);
        try (Reader reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()),
                OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
            int width = reader.getSchema().getChildren().size();
            if (width < 1 || reader.getStripes().size() > maxColumnChunks / width) throw new IOException("ORC stripe/column cardinality limit exceeded");
            long data = 0, index = 0, footer = 0, end = 3, rows = 0;
            var encodings = new ArrayList<Set<String>>();
            for (int c = 0; c < width; c++) encodings.add(new TreeSet<>());
            try (var records = (RecordReaderImpl) reader.rows()) {
                for (var stripe : reader.getStripes()) {
                    if (stripe.getLength() > maxStripeBytes || stripe.getOffset() != end) throw new IOException("ORC stripe exceeds decode limit or non-contiguous layout");
                    data = Math.addExact(data, stripe.getDataLength()); index = Math.addExact(index, stripe.getIndexLength());
                    footer = Math.addExact(footer, stripe.getFooterLength()); rows = Math.addExact(rows, stripe.getNumberOfRows());
                    end = Math.addExact(stripe.getOffset(), stripe.getLength());
                    var nativeFooter = records.readStripeFooter(stripe);
                    for (int c = 0; c < width; c++) encodings.get(c).add(nativeFooter.getColumns(reader.getSchema().getChildren().get(c).getId()).getKind().name());
                }
            }
            long bytes = Files.size(file), tail = bytes - end;
            if (rows != reader.getNumberOfRows() || tail < 1 || tail > 64L << 20) throw new IOException("invalid ORC tail/row count");
            return new OrcInspection(bytes, rows, reader.getStripes().size(), data, index, footer, tail,
                    encodings.stream().map(List::copyOf).toList());
        }
    }
}
