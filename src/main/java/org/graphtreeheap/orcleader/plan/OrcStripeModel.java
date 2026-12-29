package org.graphtreeheap.orcleader.plan;

import java.io.IOException;
import java.util.*;
import java.util.function.ToLongFunction;

/** Natural stripes determine rates; closed probe tails only anchor marginal-growth estimates. */
final class OrcStripeModel {
    private OrcStripeModel() { }
    static OrcPlan.Estimate estimate(List<OrcPlan.Probe> probes, List<OrcPlan.Region> regions, long sourceRows) throws IOException {
        return estimate(probes, regions, sourceRows, Long.MAX_VALUE);
    }
    static OrcPlan.Estimate estimate(List<OrcPlan.Probe> probes, List<OrcPlan.Region> regions, long sourceRows, long stripeRowCap) throws IOException {
        double data = 0, index = 0, dataFixed = 0, indexFixed = 0, stripeCount = 0, footerMean = 0, tailMean = 0, tailGrowth = 0, observedStripes = 0;
        for (int r = 0; r < regions.size(); r++) {
            int region = r; var series = probes.stream().filter(p -> p.region() == region).toList();
            var last = series.get(series.size() - 1); long represented = regions.get(r).rows(); double weight = (double) represented / sourceRows;
            var natural = last.stripes().stream().filter(OrcPlan.Stripe::natural).toList();
            if (natural.isEmpty() && homogeneous(probes)) {
                natural = probes.stream().filter(p -> p.region() == -1).flatMap(p -> p.stripes().stream()).filter(OrcPlan.Stripe::natural).toList();
            }
            if (!natural.isEmpty()) {
                long naturalRows = natural.stream().mapToLong(OrcPlan.Stripe::rows).sum();
                double d = natural.stream().mapToLong(OrcPlan.Stripe::dataBytes).sum() / (double) naturalRows;
                double i = natural.stream().mapToLong(OrcPlan.Stripe::indexBytes).sum() / (double) naturalRows;
                data += d * represented; index += i * represented;
                stripeCount += (double) represented * natural.size() / naturalRows;
            } else {
                double d = slope(series, OrcPlan.Probe::dataBytes), i = slope(series, OrcPlan.Probe::indexBytes);
                data += d * represented; index += i * represented;
                dataFixed += weight * Math.max(0, last.dataBytes() - d * last.rows());
                indexFixed += weight * Math.max(0, last.indexBytes() - i * last.rows());
                // No boundary observed: do not multiply one artificially closed stripe per short window.
                stripeCount += Math.max(weight, (double) represented / stripeRowCap);
            }
            footerMean += weight * last.stripeFooterBytes() / last.stripes().size();
            tailMean += weight * last.tailBytes(); tailGrowth += weight * last.tailBytesPerStripe();
            observedStripes += weight * last.stripes().size();
        }
        long stripes = Math.max(1, rounded(stripeCount));
        return new OrcPlan.Estimate(rounded(data + dataFixed * stripes), rounded(index + indexFixed * stripes),
                rounded(footerMean * stripes), Math.max(1, rounded(tailMean + tailGrowth * (stripes - observedStripes))), 3, stripes);
    }
    static boolean homogeneous(List<OrcPlan.Probe> probes) {
        var latest = new TreeMap<Integer, OrcPlan.Probe>();
        for (var p : probes) if (p.region() >= 0) latest.put(p.region(), p);
        var rates = latest.values().stream().mapToDouble(p -> (p.dataBytes() + p.indexBytes()) / (double) p.rows()).toArray();
        if (rates.length < 2) return true;
        double mean = Arrays.stream(rates).average().orElse(0);
        return Arrays.stream(rates).allMatch(r -> Math.abs(r - mean) <= .10 * Math.max(mean, 1e-9));
    }
    static double slope(List<OrcPlan.Probe> series, ToLongFunction<OrcPlan.Probe> bytes) {
        var last = series.get(series.size() - 1);
        if (series.size() < 2) return (double) bytes.applyAsLong(last) / last.rows();
        var previous = series.get(series.size() - 2);
        return Math.max(0, (double) (bytes.applyAsLong(last) - bytes.applyAsLong(previous)) / (last.rows() - previous.rows()));
    }
    static long rounded(double value) throws IOException {
        if (!Double.isFinite(value) || value >= Long.MAX_VALUE || value < -1) throw new IOException("ORC prediction overflow/invalid components");
        return (long) Math.ceil(Math.max(0, value));
    }
}
