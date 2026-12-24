# The plain values the change page and the change API read about a change's workspace and
# prediction, which the prediction and workspace adapters also use. They moved here from those
# two adapters with their text, so the web adapters reach them through
# `forward_netbox/ports/change_workflow.py` and import neither adapter. Nothing here talks to
# Forward.
from dataclasses import dataclass

from .choices import ForwardChangeStateChoices as State


@dataclass(frozen=True)
class PredictOutcome:
    """What a prediction attempt produced. Never an exception at the caller.

    `status` is one of:
      unavailable  - not live, or this licence does not include it
      unsupported  - live, but it cannot answer THIS question yet
      answered     - a real prediction
      pending      - Forward is processing the predicted snapshot
      failed       - Forward ended without a prediction

    The two non-answers are distinct on purpose. "We could not ask" and "we
    asked and it could not say" mean different things to someone deciding
    whether to approve, and collapsing them into one greyed-out panel is how a
    reader concludes the change was checked when it was not.
    """

    status: str
    reason: str = ""
    predicted_snapshot_id: str = ""
    criteria: tuple = ()
    pre_verdict: str = ""

    UNAVAILABLE = "unavailable"
    UNSUPPORTED = "unsupported"
    ANSWERED = "answered"
    # Asked, and Forward is still working / ended without an answer. Neither is
    # an answer, and neither may read as "the change was checked".
    PENDING = "pending"
    FAILED = "failed"

    @property
    def is_answer(self) -> bool:
        return self.status == self.ANSWERED


SCOPE_NOTE = (
    "The prediction covers the devices in this change's Forward workspace, on the "
    "workspace's baseline snapshot, and nothing else in the network. Predict is "
    "licensed separately by Forward and does not model every protocol. It is "
    "advisory: approval, closing and the verdict never read it."
)


# A proposal is edited while the change is unapproved.
PROPOSAL_STATES = frozenset(
    {State.DRAFT, State.SCOPED, State.BASELINED, State.STAGED, State.PREDICTED}
)
# A prediction needs the workspace baseline, so it cannot be asked before it.
PREDICTABLE_STATES = frozenset({State.BASELINED, State.STAGED, State.PREDICTED})

# A collection logs in to the live devices through the organisation's collector.
COLLECTABLE_STATES = frozenset({State.APPLIED, State.COLLECTED})

COLLECTION_WARNING = (
    "Collecting starts a live collection of the workspace's devices. Forward "
    "logs in to each device through your collector, which takes device and "
    "collector capacity, and the collection carries on in Forward if you stop "
    "waiting here. Only collect once the change has really been applied."
)
