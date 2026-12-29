package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

final class ProbeValidation {
    private ProbeValidation() { }

    static Table sample(Path input, long rows, List<OrcSampling.Region> regions, Table training,
                        int groupRows, int maxChecks, long budget, CsvOptions csv) throws IOException {
        double perRow = training.columns().stream().mapToLong(Column::retainedBytes).sum() / (double) training.rowCount();
        int count = (int) Math.min(Math.min(maxChecks, regions.size()), Math.max(0, budget / (perRow * groupRows * 1.5)));
        var intervals = new ArrayList<SampleWindow>();
        for (int i = 0; i < count; i++) {
            int r = count == 1 ? regions.size() / 2 : i * (regions.size() - 1) / (count - 1);
            var region = regions.get(r); var fit = training.sampleWindows().get(r);
            long first = region.start(), last = (region.start() + region.rows() - groupRows) / groupRows * groupRows;
            if (last < first) continue;
            long from = first + ((last - first) / groupRows / 2) * groupRows;
            if (overlaps(from, groupRows, fit)) from = first;
            if (overlaps(from, groupRows, fit)) from = last;
            if (overlaps(from, groupRows, fit)) continue;
            intervals.add(new SampleWindow(intervals.size() * groupRows, groupRows, from, -1, r, "independent-validation"));
        }
        return intervals.isEmpty() ? null : PlanningSample.readIntervals(input, rows, intervals, budget, csv, true);
    }

    private static boolean overlaps(long start, int rows, SampleWindow fit) {
        return start < fit.sourceRowStart() + fit.rows() && fit.sourceRowStart() < start + rows;
    }
}
