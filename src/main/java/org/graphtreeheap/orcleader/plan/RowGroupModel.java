package org.graphtreeheap.orcleader.plan;

import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.graphtreeheap.orcleader.bench.ParquetProbe.Chunk;
import shaded.parquet.org.apache.thrift.TBase;
import shaded.parquet.org.apache.thrift.TException;
import shaded.parquet.org.apache.thrift.TSerializer;
import shaded.parquet.org.apache.thrift.protocol.TCompactProtocol;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Data scales by complete encoded row groups. Schema, indexes and footer are modelled separately. */
final class RowGroupModel {
    record Column(List<Chunk> groups, Chunk tail, List<Double> weights) {
        Column(List<Chunk> groups, Chunk tail) { this(groups, tail, java.util.Collections.nCopies(groups.size(), 1.0)); }
        Column { groups = List.copyOf(groups); weights = List.copyOf(weights);
            if (weights.size() != groups.size() || weights.stream().anyMatch(w -> !Double.isFinite(w) || w <= 0)) throw new IllegalArgumentException("invalid row-group weights");
        }
        double mean(java.util.function.ToLongFunction<Chunk> bytes) {
            double sum = 0, mass = 0;
            for (int i = 0; i < groups.size(); i++) { sum += bytes.applyAsLong(groups.get(i)) * weights.get(i); mass += weights.get(i); }
            return mass == 0 ? 0 : sum / mass;
        }
        Chunk at(int sample, boolean lastPartial) { return lastPartial ? tail : groups.get(sample); }
        double meanData() { return mean(Chunk::dataBytes); }
        double meanUncompressed() { return mean(Chunk::uncompressedBytes); }
        ParquetPlan.ColumnEstimate estimate(long rows, ParquetLayout layout, boolean dictionary) throws IOException {
            long full = rows / layout.rowGroupRows();
            long data = rounded(full * meanData() + (tail == null ? 0 : tail.dataBytes()));
            double meanIndex = mean(Chunk::indexBytes);
            long indexes = rounded(full * meanIndex + (tail == null ? 0 : tail.indexBytes()));
            double meanMeta = 0;
            double mass = weights.stream().mapToDouble(Double::doubleValue).sum();
            for (int i = 0; i < groups.size(); i++) meanMeta += weights.get(i) * serialized(groups.get(i).metadata());
            if (mass > 0) meanMeta /= mass;
            long metadata = rounded(full * meanMeta + (tail == null ? 0 : serialized(tail.metadata())));
            List<Chunk> all = new ArrayList<>(groups); if (tail != null) all.add(tail);
            List<String> encodings = all.stream().flatMap(c -> c.encodings().stream()).distinct().sorted().toList();
            boolean fallback = dictionary && all.stream().anyMatch(Chunk::plainDataPages);
            double mean = meanData(), variance = 0;
            for (int i = 0; i < groups.size(); i++) variance += weights.get(i) * Math.pow(groups.get(i).dataBytes() - mean, 2);
            double dispersion = mean == 0 || groups.isEmpty() ? 0 : Math.sqrt(variance / mass) / mean;
            return new ParquetPlan.ColumnEstimate(data, indexes, metadata, Math.addExact(Math.addExact(data, indexes), metadata),
                    dispersion, encodings, fallback, all.size());
        }
    }

    private record Group(long data, long columnIndexes, long offsetIndexes, long metadata) { }

    static ParquetPlan.FileEstimate estimate(FileMetaData schemaTemplate, List<Column> columns,
                                              long rows, ParquetLayout layout) throws IOException {
        long full = rows / layout.rowGroupRows();
        boolean partial = rows % layout.rowGroupRows() != 0;
        long groupCount = full + (partial ? 1 : 0);
        if (groupCount > Integer.MAX_VALUE) throw new IOException("too many predicted Parquet row groups");
        double fullData = columns.stream().mapToDouble(Column::meanData).sum();
        long data = rounded(full * fullData + (partial ? columns.stream().mapToLong(c -> c.tail().dataBytes()).sum() : 0));
        // Sample metadata positions, not an unbounded list of future row groups.
        int probes = (int) Math.min(full, 32);
        double ci = 0, oi = 0;
        for (int i = 0; i < probes; i++) {
            long index = position(i, probes, full);
            Average g = averageGroup(columns, index, full, layout.rowGroupRows(), fullData, data, 0, 0, 0, false);
            ci += g.columnIndexes(); oi += g.offsetIndexes();
        }
        ci = probes == 0 ? 0 : ci / probes;
        oi = probes == 0 ? 0 : oi / probes;
        Group tail = partial ? group(columns, full, true, rows % layout.rowGroupRows(), fullData, data, 0, 0, 0, false) : null;
        long ciTotal = rounded(ci * full + (tail == null ? 0 : tail.columnIndexes()));
        long oiTotal = rounded(oi * full + (tail == null ? 0 : tail.offsetIndexes()));
        double metadata = 0;
        for (int i = 0; i < probes; i++) {
            long index = position(i, probes, full);
            metadata += averageGroup(columns, index, full, layout.rowGroupRows(), fullData, data, ciTotal, ci, oi, true).metadata();
        }
        long rowGroupMetadata = rounded((probes == 0 ? 0 : metadata / probes * full)
                + (partial ? group(columns, full, true, rows % layout.rowGroupRows(), fullData, data, ciTotal, ci, oi, true).metadata() : 0));
        FileMetaData empty = schemaTemplate.deepCopy().setRow_groups(List.of()).setNum_rows(rows);
        ByteArrayOutputStream footer = new ByteArrayOutputStream(); Util.writeFileMetaData(empty, footer);
        // Compact Thrift puts the list size into its header up to 14 elements.
        long listHeaderExtra = groupCount < 15 ? 0 : unsignedVarintBytes(groupCount);
        long footerBytes = Math.addExact(footer.size(), Math.addExact(rowGroupMetadata, listHeaderExtra));
        long indexes = Math.addExact(ciTotal, oiTotal);
        long total = Math.addExact(12, Math.addExact(data, Math.addExact(indexes, footerBytes)));
        return new ParquetPlan.FileEstimate(rows, groupCount, data, indexes, footerBytes, 12, total);
    }

    private record Average(double columnIndexes, double offsetIndexes, double metadata) { }

    private static Average averageGroup(List<Column> columns, long position, long full, long rows, double fullData,
                                        long dataTotal, long ciTotal, double meanCi, double meanOi, boolean footer) throws IOException {
        int samples = columns.get(0).groups().size();
        // Complete coverage retains the observed group at its actual position. Otherwise every
        // observed group represents every sampled future position, independently of position modulo.
        int count = samples == full ? 1 : samples;
        double ci = 0, oi = 0, metadata = 0, mass = 0;
        for (int sample = 0; sample < count; sample++) {
            var g = group(columns, position, samples == full ? (int) position : sample, false, rows,
                    fullData, dataTotal, ciTotal, meanCi, meanOi, footer);
            double weight = samples == full ? 1 : columns.get(0).weights().get(sample); mass += weight;
            ci += weight * g.columnIndexes(); oi += weight * g.offsetIndexes(); metadata += weight * g.metadata();
        }
        return new Average(ci / mass, oi / mass, metadata / mass);
    }

    private static long position(int i, int count, long total) { return count <= 1 ? 0 : (total - 1) * i / (count - 1); }

    private static Group group(List<Column> columns, long index, boolean partial, long rows, double fullData,
                                long dataTotal, long ciTotal, double meanCi, double meanOi, boolean footer) throws IOException {
        return group(columns, index, (int) index, partial, rows, fullData, dataTotal, ciTotal, meanCi, meanOi, footer);
    }

    private static Group group(List<Column> columns, long index, int sample, boolean partial, long rows, double fullData,
                                long dataTotal, long ciTotal, double meanCi, double meanOi, boolean footer) throws IOException {
        long start = 4 + rounded(index * fullData);
        long data = 0, uncompressed = 0, ci = 0, oi = 0;
        List<ColumnChunk> chunks = new ArrayList<>();
        for (Column column : columns) {
            Chunk chunkSample = column.at(sample, partial);
            long bytes = partial ? chunkSample.dataBytes() : rounded(column.meanData());
            long rawBytes = partial ? chunkSample.uncompressedBytes() : rounded(column.meanUncompressed());
            long chunkStart = start + data;
            double scale = chunkSample.dataBytes() == 0 ? 1 : (double) bytes / chunkSample.dataBytes();
            ColumnChunk chunk = chunkSample.metadata().deepCopy();
            var m = chunk.getMeta_data();
            m.setNum_values(rows).setTotal_compressed_size(bytes).setTotal_uncompressed_size(rawBytes);
            m.setData_page_offset(chunkStart + rounded((m.getData_page_offset() - chunkSample.start()) * scale));
            if (m.isSetDictionary_page_offset()) m.setDictionary_page_offset(chunkStart);
            if (chunk.getFile_offset() != 0) chunk.setFile_offset(chunkStart);
            int ciBytes = chunkSample.columnIndexBytes();
            int oiBytes = shiftedOffsetIndexBytes(chunkSample, chunkStart, scale);
            if (chunk.isSetColumn_index_offset()) chunk.setColumn_index_offset(4 + dataTotal + rounded(index * meanCi) + ci);
            if (chunk.isSetOffset_index_offset()) chunk.setOffset_index_offset(4 + dataTotal + ciTotal + rounded(index * meanOi) + oi);
            if (chunk.isSetOffset_index_length()) chunk.setOffset_index_length(oiBytes);
            chunks.add(chunk);
            ci += ciBytes; oi += oiBytes; data += bytes; uncompressed += rawBytes;
        }
        long metadata = 0;
        if (footer) {
            RowGroup group = new RowGroup(chunks, uncompressed, rows).setTotal_compressed_size(data)
                    .setFile_offset(start).setOrdinal((short) index);
            metadata = serialized(group);
        }
        return new Group(data, ci, oi, metadata);
    }

    private static int shiftedOffsetIndexBytes(Chunk sample, long start, double scale) throws IOException {
        if (sample.offsetIndex() == null) return 0;
        var offsets = sample.offsetIndex().deepCopy();
        for (var page : offsets.getPage_locations()) {
            page.setOffset(start + rounded((page.getOffset() - sample.start()) * scale));
            page.setCompressed_page_size((int) Math.max(1, rounded(page.getCompressed_page_size() * scale)));
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(); Util.writeOffsetIndex(offsets, out);
        return out.size();
    }
    static int serialized(TBase<?, ?> value) throws IOException {
        try { return new TSerializer(new TCompactProtocol.Factory()).serialize(value).length; }
        catch (TException e) { throw new IOException("cannot serialize predicted Parquet metadata", e); }
    }
    private static int unsignedVarintBytes(long n) { int bytes = 1; while ((n >>>= 7) != 0) bytes++; return bytes; }
    private static long rounded(double value) throws IOException {
        if (!Double.isFinite(value) || value < 0 || value >= Long.MAX_VALUE) throw new IOException("predicted size overflow");
        return Math.round(value);
    }
}
