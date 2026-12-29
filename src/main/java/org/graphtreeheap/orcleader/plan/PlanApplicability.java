package org.graphtreeheap.orcleader.plan;

import java.util.List;

/** Admission evidence at planning time; convert still revalidates input and budgets. */
public record PlanApplicability(String status, List<String> reasons) {
    static PlanApplicability of(Boolean admitted, List<String> reasons) {
        return new PlanApplicability(admitted == null ? "unknown-legacy-plan" : admitted ? "convertible-with-default-budgets" : "diagnostic-only", List.copyOf(reasons));
    }
}
