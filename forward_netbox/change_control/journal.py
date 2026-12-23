# Writing a change's journal entry, on main. Its own module so the change-control use
# cases that journal (actions, validation, queueing) do not import one another for it.
from extras.choices import JournalEntryKindChoices
from extras.models import JournalEntry
from netbox_branching.utilities import deactivate_branch


def write_journal(change, user, text):
    # JournalEntry is branch-aware: written with a branch active it would land in
    # that branch's schema and merge along with it. The journal belongs on main.
    with deactivate_branch():
        JournalEntry.objects.create(
            assigned_object=change,
            created_by=user,
            kind=JournalEntryKindChoices.KIND_INFO,
            comments=text,
        )
