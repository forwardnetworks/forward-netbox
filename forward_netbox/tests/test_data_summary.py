from django.template.loader import render_to_string
from django.test import SimpleTestCase

from forward_netbox.templatetags.forward_netbox_data import data_summary


class DataSummaryTest(SimpleTestCase):
    def test_values_read_as_labelled_rows_with_the_verdict_first(self):
        html = data_summary({"row_count": 3, "status": "failed", "ready": False})
        self.assertIn('<th data-summary scope="row">Row count</th>', html)
        self.assertLess(html.index("Status"), html.index("Row count"))
        self.assertIn('<span class="badge text-bg-danger">failed</span>', html)
        self.assertIn("<td>No</td>", html)

    def test_detail_is_collapsed_and_lists_of_records_are_tables(self):
        html = data_summary({"models": [{"model": "dcim.device", "rows": 2}]})
        self.assertIn("<details", html)
        self.assertNotIn("<details open", html)
        self.assertIn('<th scope="col">Model</th>', html)
        self.assertIn("dcim.device", html)

    def test_values_are_escaped(self):
        html = data_summary({"<k>": "<script>x</script>", "l": [{"a": "<b>"}]})
        self.assertNotIn("<script>", html)
        self.assertNotIn("<b>", html)
        self.assertNotIn("<k>", html.lower())

    def test_long_lists_say_how_much_is_not_shown(self):
        html = data_summary({"rows": [{"n": i} for i in range(60)]})
        self.assertIn("10 more rows are in the JSON.", html)

    def test_nothing_recorded_says_so(self):
        for empty in (None, {}, []):
            self.assertIn("No data recorded.", data_summary(empty))

    def test_the_panel_keeps_the_full_json_behind_a_closed_toggle(self):
        html = render_to_string(
            "forward_netbox/inc/data_panel.html",
            {"title": "Model Results", "data": {"a": {"b": 1}}, "copyid": "x"},
        )
        self.assertIn('<pre class="mb-0" tabindex="0" id="x">', html)
        self.assertIn("&quot;b&quot;: 1", html)
        self.assertNotIn("<details open", html)

    def test_identifiers_are_shown_as_written(self):
        html = data_summary({"Prot_BGP": 1, "numDevices": 2})
        self.assertIn(">Prot_BGP</th>", html)
        self.assertIn(">numDevices</th>", html)

    def test_no_column_of_a_record_is_left_out(self):
        html = data_summary({"rows": [{f"c{i}": i for i in range(30)}]})
        self.assertIn('<th scope="col">C29</th>', html)
