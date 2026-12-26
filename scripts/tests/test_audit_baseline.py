import unittest

from scripts import gate_surface

BASE = {"rules": {"color-contrast": "a|b"}, "overflow390": ["/x/"]}


class AuditBaselineOnlyShrinksTest(unittest.TestCase):
    def problems(self, rules, overflow):
        current = {"rules": rules, "overflow390": overflow}
        return gate_surface.check_baseline_not_grown(BASE, current)

    def test_shrinking_is_allowed(self):
        self.assertEqual(self.problems({"color-contrast": "a"}, []), [])
        self.assertEqual(self.problems({}, []), [])

    def test_a_new_rule_a_wider_pattern_or_a_new_page_is_refused(self):
        for rules, overflow in (
            ({"label": "."}, []),
            ({"color-contrast": "a|b|."}, []),
            ({}, ["/x/", "/y/"]),
        ):
            self.assertEqual(len(self.problems(rules, overflow)), 1)
