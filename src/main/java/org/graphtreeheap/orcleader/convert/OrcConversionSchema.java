package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.OrcColumnWriter;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.plan.OrcPlan;
import org.graphtreeheap.orcleader.table.ColumnType;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;

/** Native constraints without an ORC equivalent are refused, rather than hidden in user metadata. */
record OrcConversionSchema(TypeDescription schema, Map<String, byte[]> metadata) {
    static OrcConversionSchema admit(Path input, OrcPlan plan, ConversionOptions options) throws IOException {
        var admitted = SourceDescription.inspect(input, plan.source(), plan.schema(), options);
        var schema = TypeDescription.createStruct(); var metadata = new TreeMap<String, byte[]>();
        if (input.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".orc")) {
            try (Reader reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(input.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
                schema = reader.getSchema().clone();
                for (String key : reader.getMetadataKeys()) { var buffer = reader.getMetadataValue(key).duplicate(); byte[] value = new byte[buffer.remaining()]; buffer.get(value); metadata.put(key, value); }
            }
        } else {
            for (int c = 0; c < plan.schema().size(); c++) {
                var field = admitted.fields().getType(c).asPrimitiveType(); var logical = field.getLogicalTypeAnnotation();
                if (field.getRepetition() != Type.Repetition.OPTIONAL || field.getId() != null) {
                    throw new IOException("ORC cannot preserve required/nullability constraints or field IDs: " + field.getName());
                }
                var type = plan.schema().get(c).type().columnType(); var target = OrcColumnWriter.orcType(type);
                if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation integer) {
                    if (!integer.isSigned()) throw new IOException("ORC has no unsigned integer type: " + field.getName());
                    target = switch (integer.getBitWidth()) { case 8 -> TypeDescription.createByte(); case 16 -> TypeDescription.createShort(); case 32 -> TypeDescription.createInt(); case 64 -> TypeDescription.createLong(); default -> throw new IOException("unsupported integer width"); };
                } else if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp) {
                    target = timestamp.isAdjustedToUTC() ? TypeDescription.createTimestampInstant() : TypeDescription.createTimestamp();
                } else if (logical != null && !(logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation)
                        && !(logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) && !(logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation)) {
                    throw new IOException("ORC cannot preserve logical type " + logical + ": " + field.getName());
                }
                schema.addField(field.getName(), target);
            }
            // Preserve all source KVs, including null values, in an unambiguous binary namespace.
            for (var entry : admitted.metadata().entrySet()) {
                String key = "orcleader.parquet.user." + Base64.getUrlEncoder().withoutPadding().encodeToString(entry.getKey().getBytes(StandardCharsets.UTF_8));
                byte[] text = entry.getValue() == null ? new byte[0] : entry.getValue().getBytes(StandardCharsets.UTF_8);
                byte[] value = new byte[text.length + 1]; value[0] = (byte) (entry.getValue() == null ? 0 : 1); System.arraycopy(text, 0, value, 1, text.length); metadata.put(key, value);
            }
        }
        for (var field : plan.schema()) if (field.type().columnType().isTimestamp()) {
            String unit = field.type().kind() == ColumnType.Kind.TIMESTAMP_MILLIS ? "millis" : "micros";
            metadata.putIfAbsent(OrcTableReader.TIMESTAMP_UNIT_KEY + "." + field.name(), unit.getBytes(StandardCharsets.UTF_8));
        }
        return new OrcConversionSchema(schema, Collections.unmodifiableMap(metadata));
    }
}
