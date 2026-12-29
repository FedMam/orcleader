package org.graphtreeheap.orcleader.plan;

import java.util.List;

/** Price unobserved growth conservatively; this empirical score is not a confidence bound. */
final class OrcCandidateRanking {
    private OrcCandidateRanking() { }
    static int coverage(OrcPlan.Trial trial, int regions, boolean complete) {
        if (complete) return regions;
        boolean shared = OrcStripeModel.homogeneous(trial.probes()) && trial.probes().stream().filter(p -> p.region() == -1)
                .flatMap(p -> p.stripes().stream()).anyMatch(OrcPlan.Stripe::natural);
        int covered = 0;
        for (int r = 0; r < regions; r++) {
            int region = r;
            var last = trial.probes().stream().filter(p -> p.region() == region).max(java.util.Comparator.comparingInt(OrcPlan.Probe::rows));
            if (shared || last.isPresent() && last.get().stripes().stream().anyMatch(OrcPlan.Stripe::natural)) covered++;
        }
        return covered;
    }
    static long score(OrcPlan.Trial trial, List<OrcPlan.Region> regions, boolean complete) {
        if (complete) return trial.predictedBytes();
        boolean shared = OrcStripeModel.homogeneous(trial.probes()) && trial.probes().stream().filter(p -> p.region() == -1)
                .flatMap(p -> p.stripes().stream()).anyMatch(OrcPlan.Stripe::natural);
        double score = trial.predictedBytes();
        for (int r = 0; r < regions.size(); r++) {
            int region = r;
            var series = trial.probes().stream().filter(p -> p.region() == region).toList();
            if (series.isEmpty()) continue;
            var last = series.get(series.size() - 1);
            if (shared || last.stripes().stream().anyMatch(OrcPlan.Stripe::natural)) continue;
            double maximumRate = series.stream().mapToDouble(p -> ((double) p.dataBytes() + p.indexBytes()) / p.rows()).max().orElse(0);
            double fittedRate = OrcStripeModel.slope(series, OrcPlan.Probe::dataBytes) + OrcStripeModel.slope(series, OrcPlan.Probe::indexBytes);
            score += Math.max(0, maximumRate - fittedRate) * regions.get(r).rows();
        }
        return score >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) Math.ceil(score);
    }
    static int select(List<OrcPlan.Trial> trials, List<OrcPlan.Region> regions, boolean complete) {
        int best = -1; long bestScore = Long.MAX_VALUE;
        for (int i = 0; i < trials.size(); i++) {
            var trial = trials.get(i); if (!"ok".equals(trial.status())) continue;
            long score = score(trial, regions, complete);
            if (best < 0 || score < bestScore || score == bestScore && trial.predictedBytes() < trials.get(best).predictedBytes()) {
                best = i; bestScore = score;
            }
        }
        return best;
    }
}
