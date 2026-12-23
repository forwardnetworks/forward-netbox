ARG NETBOX_VER=v4.8.0-beta1

FROM netboxcommunity/netbox:${NETBOX_VER}
# An ARG before FROM is out of scope after it; the steps below read the version.
ARG NETBOX_VER

ARG PACKAGE=${PACKAGE:-'-e .'}

# The upgrade gate stands up a *previous* release, whose supported runtime is
# not this one: 2.6.6 pinned netboxlabs-netbox-branching==1.1.1, and pinning
# 1.1.2 over it makes the resolution unsatisfiable rather than merely old. The
# from-side of an upgrade therefore builds against its own constraints file.
ARG CONSTRAINTS=/source/constraints.txt

WORKDIR /source
COPY . /source
COPY development/launch-netbox.sh /opt/netbox/launch-netbox.sh
RUN chmod +x /opt/netbox/launch-netbox.sh

# NetBox 4.7 needs netbox-branching 1.2, which has its own constraints file, and can
# boot three more optional plugins than 4.8 can.
# Only the default is replaced on 4.7: the upgrade gate passes its own file for the previous release.
RUN case "${NETBOX_VER}:${CONSTRAINTS}" in v4.7.*:/source/constraints.txt) cp /source/development/constraints-netbox-4.7.txt /tmp/constraints.txt ;; *) cp ${CONSTRAINTS} /tmp/constraints.txt ;; esac
RUN uv pip install --constraint /tmp/constraints.txt ${PACKAGE}
# One of the five optional plugins can run on NetBox 4.8: netbox-routing 0.5.1.
# netbox-dlm, netbox-validity and netbox-peering-manager declare
# `max_version = "4.7.99"` and netbox-cisco-aci `"4.6.99"`, and NetBox refuses to
# start with a plugin outside its declared range, so the image installs only
# what can boot; the others return here the moment their upstreams raise the ceiling.
RUN uv pip install --constraint /tmp/constraints.txt netbox-routing
RUN case "${NETBOX_VER}" in v4.7.*) uv pip install --constraint /tmp/constraints.txt netbox-dlm netbox-validity netbox-peering-manager ;; esac
RUN uv pip install "watchdog[watchmedo]"
RUN uv pip install coverage

WORKDIR /opt/netbox/netbox

CMD [ "/opt/netbox/docker-entrypoint.sh", "/opt/netbox/launch-netbox.sh" ]
