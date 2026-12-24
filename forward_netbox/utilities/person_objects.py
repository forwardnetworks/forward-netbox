# Whether anything a person made points at an object a sync step made: a journal entry,
# a tag, a disk, a service, any reverse or generic relation. The VMware sync and the
# Kubernetes step both keep an object that holds one, each passing its own tag and
# owner-tag prefix. It moved here from `sync_vmware_apply.py` so the Kubernetes step
# does not import the VMware one.


def _person_tags(obj, *, own_tag, owner_tag_prefix):
    """Tags on the object other than the step's own."""
    return obj.tags.exclude(slug=own_tag).exclude(slug__startswith=owner_tag_prefix)


def holds_person_objects(obj, *, own_tag, owner_tag_prefix, released=()):
    """Whether anything that the step did not make points at the object.

    A step's object has nothing of its own but what the step made; a
    journal entry, a contact, an image, a bookmark, a disk, a service, an FHRP,
    tunnel or L2VPN termination, a cable, an interface or anything else a person
    added keeps it, and so does a tag a person added. Hidden relations are
    included (Django leaves `related_name="+"` out of `related_objects`), and so
    are the generic ones. `released` names related models the delete unassigns
    instead of deleting (an interface's addresses and MACs).

    ``own_tag`` and ``owner_tag_prefix`` name the step whose objects these are:
    `sync_vmware_apply.holds_person_objects` passes the VMware sync's, and
    `sync_kubernetes_apply` the Kubernetes step's.
    """
    from django.contrib.contenttypes.fields import GenericRel
    from django.contrib.contenttypes.fields import GenericRelation

    def tagged_by_the_step(queryset, model):
        if any(field.name == "tags" for field in model._meta.get_fields()):
            return queryset.exclude(tags__slug=own_tag)
        return queryset

    if _person_tags(obj, own_tag=own_tag, owner_tag_prefix=owner_tag_prefix).exists():
        return True
    # django-taggit gives every tagged model a `tagged_items` GenericRelation
    # to its tag through model. Those rows are the object's own tags, which
    # `_person_tags` has just read; counted here, the sync's own tag would
    # keep every object it made.
    tag_through = obj._meta.get_field("tags").through
    for relation in obj._meta.get_fields():
        if isinstance(relation, GenericRelation):
            related = relation.related_model
            if related in released or related is tag_through:
                continue
            queryset = tagged_by_the_step(getattr(obj, relation.name).all(), related)
            if queryset.exists():
                return True
    for relation in obj._meta.get_fields(include_hidden=True):
        if not (relation.auto_created and not relation.concrete):
            continue
        if isinstance(relation, GenericRel):
            # The far side of another model's GenericRelation (a site's
            # `clusters`, say): that is the object's own scope, not something
            # pointing at it. Generic relations onto the object are read above.
            continue
        remote = getattr(relation, "field", None)
        related = getattr(relation, "related_model", None)
        if remote is None or related is None:
            continue
        # Reverse many-to-many memberships count as well (a ConfigContext's
        # `clusters`, a Service's `ipaddresses`): deleting the object drops it
        # from the person's set, which for a ConfigContext widens its scope.
        if related in released:
            continue
        queryset = related._base_manager.filter(**{remote.name: obj.pk})
        if tagged_by_the_step(queryset, related).exists():
            return True
    return False
