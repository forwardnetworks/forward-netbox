# The composition root gives the web pages the four jobs they queue.
#
# Each method reads the job class from `jobs` when it is called, so a test that replaces a
# class's `enqueue` there changes what the pages queue.
from . import jobs


class WebJobsWiring:
    def enqueue_device_analysis_refresh(self, sync, user, *, name):
        return jobs.DeviceAnalysisRefreshJob.enqueue(
            instance=sync, user=user, name=name
        )

    def enqueue_scope_reconciliation(self, sync, user, *, name):
        return jobs.ScopeReconciliationJob.enqueue(instance=sync, user=user, name=name)

    def enqueue_device_scope_tag_reconciliation(self, sync, user, *, name):
        return jobs.DeviceScopeTagReconciliationJob.enqueue(
            instance=sync, user=user, name=name
        )

    def enqueue_module_readiness(self, sync, user, *, name):
        return jobs.ModuleReadinessJob.enqueue(instance=sync, user=user, name=name)


WEB_JOBS = WebJobsWiring()
