from pathlib import Path
import tempfile
import unittest
from check_docs import check


class DocumentationLinksTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name); (self.root / 'docs').mkdir()

    def write(self, text):
        (self.root / 'README.md').write_text(text)
        return check(self.root)

    def test_missing_review_report_is_reported(self):
        issues = self.write('[review](docs/REVIEW-FIXES.md)')
        self.assertEqual(1, len(issues)); self.assertIn('target does not exist', issues[0])

    def test_sibling_workspace_link_is_rejected_even_when_file_exists(self):
        (self.root / 'project').mkdir(); (self.root / 'PLAN.md').write_text('plan')
        (self.root / 'project/README.md').write_text('[plan](../PLAN.md)')
        self.assertIn('outside the repository', check(self.root / 'project')[0])

    def test_repository_plan_and_specs_are_valid(self):
        (self.root / 'docs/PLAN.md').write_text('[specs](SPECS.md)')
        (self.root / 'docs/SPECS.md').write_text('specs')
        self.assertEqual([], self.write('[plan](docs/PLAN.md)'))

    def test_examples_are_not_treated_as_links(self):
        self.assertEqual([], self.write('```markdown\n[x](missing.md)\n```\n`[x](missing.md)`\n'))

    def test_external_links_and_same_document_fragments_need_no_network(self):
        self.assertEqual([], self.write('[site](https://example.invalid/path)\n[heading](#heading)'))

    def test_images_and_reference_targets_are_checked(self):
        issues = self.write('![diagram](missing.png)\n[plan]: docs/missing.md "title"')
        self.assertEqual(2, len(issues))

    def test_escaped_and_angle_bracket_paths_are_supported(self):
        (self.root / 'docs/a b.md').write_text('text')
        self.assertEqual([], self.write('[one](docs/a%20b.md)\n[two](<docs/a b.md>)'))


if __name__ == '__main__':
    unittest.main()
