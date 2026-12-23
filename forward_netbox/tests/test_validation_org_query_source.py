from django.test import TestCase

from forward_netbox.utilities.validation_org_query import (
    build_validation_org_query_source,
)


class ValidationOrgQuerySourceCredentialTest(TestCase):
    """The unsaved bootstrap source must be able to reach Forward."""

    def test_bootstrap_source_gives_a_client_with_the_supplied_password(self):
        source = build_validation_org_query_source(
            source_name="validation-source",
            url="https://fwd.app",
            username="user@example.com",
            password="example-password",
            network_id="1",
        )

        self.assertEqual(source.get_client().password, "example-password")
        self.assertNotEqual(source.parameters["password"], "example-password")
        self.assertIsNone(source.pk)
