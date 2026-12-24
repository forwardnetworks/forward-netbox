# The implementations of the change-control ports, wired in the composition root: each
# operation calls the code its caller called directly before. They reach adapters (the
# Forward workspace and prediction modules) as well as use cases, which only the composition
# root may do. Each operation looks its function up in its module when it is called, so a
# test that replaces one there still changes what runs.
from .change_control import actions
from .change_control import capabilities
from .change_control import predict
from .change_control import workspace


class ChangeControlServicesWiring:
    def journal(self, change, user, text):
        return actions._journal(change, user, text)

    def cached_capabilities(self, source):
        return capabilities.cached_capabilities(source)

    def probe(self, call):
        return capabilities._probe(call)


class ForwardWorkspaceWiring:
    def open_workspace_api(self, source):
        return workspace.ForwardWorkspaceApi(source)

    def open_api(self, change, api):
        return workspace._open_api(change, api)

    def refresh_snapshots(self, change, **kwargs):
        return workspace.refresh_snapshots(change, **kwargs)

    def discard_prediction(self, change, **kwargs):
        return predict.discard_prediction(change, **kwargs)


CHANGE_CONTROL_SERVICES = ChangeControlServicesWiring()
FORWARD_WORKSPACE = ForwardWorkspaceWiring()
