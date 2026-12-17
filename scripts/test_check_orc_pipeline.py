import copy
import unittest
from check_orc_pipeline import quality_metrics


class OrcQualityEvidenceTest(unittest.TestCase):
    def evidence(self, complete_search=True, complete_input=True):
        return dict(sampling=dict(completeInput=complete_input), searchComplete=complete_search,
                    selectedTrial=0, trials=[dict(configuration={'codec': 'NONE'}, status='ok', predictedBytes=100, probeBytes=100)])

    def test_incomplete_search_never_produces_oracle_regret(self):
        plan = self.evidence(complete_search=False)
        self.assertEqual((0, None), quality_metrics(plan, plan))

    def test_partial_input_never_produces_oracle_regret(self):
        plan = self.evidence(complete_input=False)
        self.assertEqual((None, None), quality_metrics(plan, plan))

    def test_full_space_compares_the_selected_configuration(self):
        evidence = self.evidence()
        plan = copy.deepcopy(evidence)
        plan['sampling']['completeInput'] = False
        plan['trials'][0]['predictedBytes'] = 110
        evidence['trials'].append(dict(configuration={'codec': 'ZSTD'}, status='ok', predictedBytes=80, probeBytes=80))
        evidence['selectedTrial'] = 1
        self.assertEqual((.1, .25), quality_metrics(plan, evidence))


if __name__ == '__main__':
    unittest.main()
