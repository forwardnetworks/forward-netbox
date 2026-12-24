# `Require diff` governs what a sync may run. The audit needs the complete result
# and never runs a diff, so the setting does not stop it measuring.
from forward_netbox.tests.complete_result_fixtures import (
    CompleteResultAuditTestCase,
)
from forward_netbox.tests.complete_result_fixtures import vlan_row


class RequireDiffSyncIsStillMeasuredTest(CompleteResultAuditTestCase):
    def test_require_diff_sync_is_measured_from_the_complete_result(self):
        self.standard_maps({"ipam.vlan": [vlan_row(1)]})
        self.sync.parameters["diff_fallback_mode"] = "require_diff"
        self.sync.save()
        vlans = self.vlans(1, 2)

        self.assertMeasured(self.audit(), "ipam.vlan", [vlans[2]])
