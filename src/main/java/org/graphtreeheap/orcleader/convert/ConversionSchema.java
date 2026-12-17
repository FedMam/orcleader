package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.ParquetColumnWriter;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.plan.*;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Explicit lossless mappings. Unsupported semantic constraints fail before creating output. */
record ConversionSchema(MessageType parquet, Map<String, String> metadata) {
    static ConversionSchema admit(Path input, ParquetPlan plan, ConversionOptions options) throws IOException {
        var description = FlatSourceSchema.inspect(input);
        if (!description.rawSchema().equals(plan.source().rawSchema()) || (description.rows() >= 0 && description.rows() != plan.source().rows())) {
            throw new IOException("source schema/row count differs from the plan");
        }
        var fields = new ArrayList<Type>();
        var metadata = new TreeMap<String, String>();
        String name = input.getFileName().toString().toLowerCase(Locale.ROOT), root = "orcleader";
        var path = new org.apache.hadoop.fs.Path(input.toAbsolutePath().toString());
        if (name.endsWith(".parquet")) {
            if (plan.source().csvOptions() != null) throw new IOException("native source has CSV settings");
            for (var group : FileInspection.readFooter(input).getRow_groups()) for (var chunk : group.getColumns()) {
                if (chunk.getMeta_data().isSetKey_value_metadata() && !chunk.getMeta_data().getKey_value_metadata().isEmpty()) {
                    throw new IOException("column-chunk user metadata cannot be remapped to new row groups");
                }
            }
            try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
                var original = reader.getFooter().getFileMetaData(); root = original.getSchema().getName();
                metadata.putAll(original.getKeyValueMetaData());
                for (int i = 0; i < original.getSchema().getFieldCount(); i++) {
                    PrimitiveType field = original.getSchema().getType(i).asPrimitiveType();
                    var type = ParquetTableReader.mapType(field); checkField(plan, i, field.getName(), type);
                    if (field.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY && !type.isDecimal()) {
                        throw new IOException("fixed-length binary conversion is not supported: " + field.getName());
                    }
                    var physical = type.isDecimal() ? ParquetColumnWriter.primitiveFor(field.getName(), type).getPrimitiveTypeName()
                            : field.getPrimitiveTypeName();
                    if (physical != field.getPrimitiveTypeName() && metadata.containsKey("parquet.avro.schema")) {
                        throw new IOException("decimal physical normalization would invalidate embedded Avro schema");
                    }
                    fields.add(build(field.getName(), physical, field.getRepetition(), field.getLogicalTypeAnnotation(), field.getId()));
                }
            }
        } else if (name.endsWith(".orc")) {
            if (plan.source().csvOptions() != null) throw new IOException("native source has CSV settings");
            try (var reader = OrcFile.createReader(path, OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
                var schema = reader.getSchema();
                if (reader.getColumnEncryptionKeys().length > 0) throw new IOException("encrypted ORC conversion is not supported");
                if (!schema.getAttributeNames().isEmpty() || schema.getChildren().stream().anyMatch(f -> !f.getAttributeNames().isEmpty())) {
                    throw new IOException("ORC type attributes require an explicit semantic mapping");
                }
                for (var stripe : reader.getStripes()) if (stripe.getLength() > options.maxDecodeGroupBytes()) throw new IOException("ORC stripe exceeds decode byte limit");
                for (var stripeStats : reader.getStripeStatistics()) {
                    long variableBytes = 0;
                    for (var field : schema.getChildren()) {
                        if (field.getCategory() == TypeDescription.Category.STRING || field.getCategory() == TypeDescription.Category.BINARY) {
                            long bytes = variableBytes(stripeStats.getColumn(field.getId()), field.getCategory());
                            if (bytes < 0 || bytes > options.maxDecodeGroupBytes() - variableBytes) throw new IOException("ORC variable-length stripe data exceeds decode limit or lacks size statistics");
                            variableBytes += bytes;
                        }
                    }
                }
                for (int i = 0; i < schema.getChildren().size(); i++) {
                    var field = schema.getChildren().get(i); String fieldName = schema.getFieldNames().get(i);
                    if (field.getCategory() == TypeDescription.Category.CHAR || field.getCategory() == TypeDescription.Category.VARCHAR) {
                        throw new IOException("ORC CHAR/VARCHAR semantic constraints cannot be represented losslessly: " + fieldName);
                    }
                    var type = OrcTableReader.mapType(field);
                    if (type.isTimestamp()) type = OrcTableReader.timestampType(reader, fieldName);
                    checkField(plan, i, fieldName, type);
                    var canonical = ParquetColumnWriter.primitiveFor(fieldName, type);
                    var logical = canonical.getLogicalTypeAnnotation();
                    if (type.isTimestamp()) logical = LogicalTypeAnnotation.timestampType(field.getCategory() == TypeDescription.Category.TIMESTAMP_INSTANT,
                            type.kind() == org.graphtreeheap.orcleader.table.ColumnType.Kind.TIMESTAMP_MILLIS
                                    ? LogicalTypeAnnotation.TimeUnit.MILLIS : LogicalTypeAnnotation.TimeUnit.MICROS);
                    if (field.getCategory() == TypeDescription.Category.BYTE) logical = LogicalTypeAnnotation.intType(8, true);
                    if (field.getCategory() == TypeDescription.Category.SHORT) logical = LogicalTypeAnnotation.intType(16, true);
                    fields.add(build(fieldName, canonical.getPrimitiveTypeName(), Type.Repetition.OPTIONAL, logical, null));
                }
                metadata.put("orcleader.source.orc.schema", schema.toString());
                for (String key : reader.getMetadataKeys()) {
                    var buffer = reader.getMetadataValue(key).duplicate(); byte[] bytes = new byte[buffer.remaining()]; buffer.get(bytes);
                    String encodedKey = Base64.getUrlEncoder().withoutPadding().encodeToString(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    metadata.put("orcleader.orc.user." + encodedKey, Base64.getEncoder().encodeToString(bytes));
                }
            }
        } else {
            if (plan.source().csvOptions() == null || options.csvSchema() == null) throw new IOException("CSV conversion requires --csv-schema and planned CSV options");
            var json = PlanIO.readJson(options.csvSchema());
            if (json.size() != 1 || !json.path("fields").isArray() || json.path("fields").size() != plan.schema().size()) throw new IOException("invalid explicit CSV schema");
            for (int i = 0; i < plan.schema().size(); i++) {
                var field = json.path("fields").get(i); var planned = plan.schema().get(i);
                if (field.size() != 3 || !field.path("name").isTextual() || !field.path("type").asText().equals("STRING")
                        || planned.type().kind() != org.graphtreeheap.orcleader.table.ColumnType.Kind.STRING
                        || !planned.name().equals(field.path("name").asText()) || !field.path("nullable").isBoolean()) {
                    throw new IOException("CSV schema must match planned STRING columns and declare nullable");
                }
                fields.add(build(planned.name(), PrimitiveType.PrimitiveTypeName.BINARY,
                        field.path("nullable").booleanValue() ? Type.Repetition.OPTIONAL : Type.Repetition.REQUIRED,
                        LogicalTypeAnnotation.stringType(), null));
            }
        }
        if (fields.size() != plan.schema().size()) throw new IOException("source field count differs from plan");
        long metadataBytes = 0;
        for (var entry : metadata.entrySet()) metadataBytes = Math.addExact(metadataBytes,
                entry.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length + (entry.getValue() == null ? 0 : entry.getValue().getBytes(java.nio.charset.StandardCharsets.UTF_8).length));
        if (metadataBytes > 16L << 20) throw new IOException("source metadata exceeds 16 MiB limit");
        return new ConversionSchema(new MessageType(root, fields), Collections.unmodifiableMap(metadata));
    }
    static long variableBytes(org.apache.orc.OrcProto.ColumnStatistics stats, TypeDescription.Category category) throws IOException {
        if (stats.hasNumberOfValues() && stats.getNumberOfValues() == 0) return 0;
        if (category == TypeDescription.Category.STRING && stats.hasStringStatistics() && stats.getStringStatistics().hasSum()) {
            return stats.getStringStatistics().getSum();
        }
        if (category == TypeDescription.Category.BINARY && stats.hasBinaryStatistics() && stats.getBinaryStatistics().hasSum()) {
            return stats.getBinaryStatistics().getSum();
        }
        throw new IOException("ORC stripe lacks explicit variable-length size statistics");
    }
    private static void checkField(ParquetPlan plan, int index, String name, org.graphtreeheap.orcleader.table.ColumnType type) throws IOException {
        if (index >= plan.schema().size() || !name.equals(plan.schema().get(index).name()) || !type.equals(plan.schema().get(index).type().columnType())) {
            throw new IOException("source field differs from plan: " + name);
        }
    }
    private static PrimitiveType build(String name, PrimitiveType.PrimitiveTypeName physical, Type.Repetition repetition,
                                       LogicalTypeAnnotation logical, Type.ID id) {
        var builder = Types.primitive(physical, repetition);
        if (logical != null) builder.as(logical);
        if (id != null) builder.id(id.intValue());
        return builder.named(name);
    }
}
