package org.graphtreeheap.orcleader.convert;

import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.ParquetColumnWriter;
import org.graphtreeheap.orcleader.corpus.ParquetTableReader;
import org.graphtreeheap.orcleader.plan.ParquetPlan;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Parquet target mapping, including compatibility with embedded Avro schemas. */
record ConversionSchema(MessageType parquet, Map<String, String> metadata) {
    static ConversionSchema admit(Path input, ParquetPlan plan, ConversionOptions options) throws IOException {
        var source = SourceDescription.inspect(input, plan.source(), plan.schema(), options);
        var fields = new ArrayList<Type>();
        for (var raw : source.fields().getFields()) {
            var field = raw.asPrimitiveType();
            var type = ParquetTableReader.mapType(field);
            var physical = type.isDecimal() ? ParquetColumnWriter.primitiveFor(field.getName(), type).getPrimitiveTypeName()
                    : field.getPrimitiveTypeName();
            if (physical != field.getPrimitiveTypeName() && source.metadata().containsKey("parquet.avro.schema")) {
                throw new IOException("decimal physical normalization would invalidate embedded Avro schema");
            }
            var builder = Types.primitive(physical, field.getRepetition());
            if (field.getLogicalTypeAnnotation() != null) builder.as(field.getLogicalTypeAnnotation());
            if (field.getId() != null) builder.id(field.getId().intValue());
            fields.add(builder.named(field.getName()));
        }
        return new ConversionSchema(new MessageType(source.fields().getName(), fields), source.metadata());
    }
}
