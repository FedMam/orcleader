package org.graphtreeheap.orcleader.plan;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OrcCandidateRankingTest {
    private OrcPlan.Probe probe(int region, long bytes, boolean natural) {
        return new OrcPlan.Probe(region, region * 100L, 100, bytes, 0, 10, 10,
                List.of(new OrcPlan.Stripe(100, bytes, 0, 10, natural)), 1);
    }
    private OrcPlan.Trial trial(long predicted, List<OrcPlan.Probe> probes) {
        return new OrcPlan.Trial(OrcConfiguration.defaults().get(0), "ok", "", predicted, 100, 200, 2,
                new OrcPlan.Estimate(predicted - 14, 0, 10, 1, 3, 2), List.of(), probes);
    }
    @Test void aSmallUnobservedRegionDoesNotDiscardOtherwiseGoodCompression() {
        var regions = List.of(new OrcPlan.Region(0, 100), new OrcPlan.Region(100, 10000));
        var plain = trial(100114, List.of(probe(0, 100, true), probe(1, 1000, true)));
        var compressed = trial(10024, List.of(probe(0, 10, false), probe(1, 100, true)));
        assertEquals(2, OrcCandidateRanking.coverage(plain, 2, false));
        assertEquals(1, OrcCandidateRanking.coverage(compressed, 2, false));
        assertEquals(1, OrcCandidateRanking.select(List.of(plain, compressed), regions, false));
        assertEquals(1, OrcCandidateRanking.select(List.of(plain, compressed), regions, true));
    }
}
