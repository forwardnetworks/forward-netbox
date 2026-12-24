# The REST API's OpenAPI schema declares the removal action's body: `{"preview_job":
# N}`, the preview job reviewed. A client generated from the schema could otherwise
# never send it, and every removal it queued would be refused. The schema is generated
# for this one action only, so nothing else in the project can make this test fail.
from django.test import TestCase


class RemovalRequestBodyIsDeclaredTest(TestCase):
    def operation(self):
        from drf_spectacular.generators import SchemaGenerator

        from forward_netbox.api.urls import router

        patterns = [
            pattern
            for pattern in router.urls
            if "site-move-remove-vlans" in str(pattern.pattern)
        ]
        self.assertTrue(patterns, "no URL pattern for the removal action")
        schema = SchemaGenerator(patterns=patterns).get_schema(
            request=None, public=True
        )
        paths = [p for p in schema["paths"] if p.endswith("/site-move-remove-vlans/")]
        self.assertEqual(len(paths), 1, sorted(schema["paths"]))
        return schema, schema["paths"][paths[0]]["post"]

    def resolve(self, schema, node):
        ref = node.get("$ref")
        if ref:
            return schema["components"]["schemas"][ref.rsplit("/", 1)[-1]]
        return node

    def test_the_removal_action_declares_preview_job_as_an_integer(self):
        schema, operation = self.operation()

        body = self.resolve(
            schema,
            operation["requestBody"]["content"]["application/json"]["schema"],
        )

        self.assertIn("preview_job", body.get("properties", {}))
        self.assertEqual(body["properties"]["preview_job"]["type"], "integer")
