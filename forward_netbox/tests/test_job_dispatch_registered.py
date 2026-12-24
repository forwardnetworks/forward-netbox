from django.test import SimpleTestCase

from forward_netbox import jobs
from forward_netbox.ports import job_dispatch


class JobDispatchRegisteredTest(SimpleTestCase):
    def test_start_up_registered_the_job_module_implementation(self):
        self.assertIs(job_dispatch.get(), jobs.JOB_DISPATCH)

    def test_the_implementation_answers_every_operation_of_the_port(self):
        implementation = job_dispatch.get()

        for name in (
            "enqueue_change_validation",
            "enqueue_change_verify",
            "complete_recovered_sync_producers",
            "enqueue_post_sync_overlays",
            "terminate_job_once",
            "validation_job_class",
            "dependency_preview_job_class",
        ):
            self.assertTrue(callable(getattr(implementation, name)), name)

    def test_the_job_classes_are_the_ones_the_job_module_defines(self):
        implementation = job_dispatch.get()

        self.assertIs(implementation.validation_job_class(), jobs.ValidationJob)
        self.assertIs(
            implementation.dependency_preview_job_class(), jobs.DependencyPreviewJob
        )
