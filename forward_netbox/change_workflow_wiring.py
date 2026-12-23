# The implementation of the change workflow port, wired in the composition root: each operation
# calls the code its caller called directly before. It reaches adapters (the Forward workspace
# and prediction modules, the branch gate), which only the composition root may do. Each
# operation looks its function up in its module when it is called, so a test that replaces one
# there still changes what runs.
from .change_control import branch_gate
from .change_control import predict
from .change_control import workspace


class ChangeWorkflowWiring:
    def adopt_workspace(self, *args, **kwargs):
        return workspace.adopt_workspace(*args, **kwargs)

    def collect_snapshot(self, *args, **kwargs):
        return workspace.collect_snapshot(*args, **kwargs)

    def collection_access(self, *args, **kwargs):
        return workspace.collection_access(*args, **kwargs)

    def create_workspace(self, *args, **kwargs):
        return workspace.create_workspace(*args, **kwargs)

    def delete_remote_change_set(self, *args, **kwargs):
        return predict.delete_remote_change_set(*args, **kwargs)

    def merge_gate(self, *args, **kwargs):
        return branch_gate.merge_gate(*args, **kwargs)

    def predict_enabled(self, *args, **kwargs):
        return predict.predict_enabled(*args, **kwargs)

    def prediction_is_stale(self, *args, **kwargs):
        return predict.prediction_is_stale(*args, **kwargs)

    def proposal_entries(self, *args, **kwargs):
        return predict.proposal_entries(*args, **kwargs)

    def refresh_prediction(self, *args, **kwargs):
        return predict.refresh_prediction(*args, **kwargs)

    def render_predict_panel(self, *args, **kwargs):
        return predict.render_predict_panel(*args, **kwargs)

    def save_proposal(self, *args, **kwargs):
        return predict.save_proposal(*args, **kwargs)

    def start_prediction(self, *args, **kwargs):
        return predict.start_prediction(*args, **kwargs)


CHANGE_WORKFLOW = ChangeWorkflowWiring()
