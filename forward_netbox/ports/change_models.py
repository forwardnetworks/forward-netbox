# The change-control models, re-exported from the domain so an adapter reaches them through
# a port. Import it where the model is used, inside the function, as the adapters imported
# the model module before: importing it loads the models.
from ..models import ForwardChange
from ..models import ForwardChangeProposal

__all__ = ["ForwardChange", "ForwardChangeProposal"]
