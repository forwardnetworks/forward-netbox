# The branch-link check, re-exported from the domain so a primary adapter reaches it
# through a port. The name is the one the REST API imported from
# `change_control/branch_link.py`.
from ..change_control.branch_link import branch_blocker

__all__ = ["branch_blocker"]
