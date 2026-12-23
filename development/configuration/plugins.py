# Add your plugins and plugin settings here.
# Of course uncomment this file out.
# To learn how to build images with your required plugins
# See https://github.com/netbox-community/netbox-docker/wiki/Using-Netbox-Plugins
# The development and CI runtime enables every optional integration that can
# boot on this NetBox, so adapter regressions cannot hide behind skipped tests.
# On 4.8 that is one of the five: netbox-routing 0.5.1, which declares no
# max_version (the lane run shows whether it boots). netbox-dlm 0.10.1,
# netbox-validity 3.6.1 and netbox-peering-manager 0.3.1 declare
# `max_version = "4.7.99"` and netbox-cisco-aci `"4.6.99"`; NetBox refuses to
# start with a plugin outside its range, so their tests skip on this runtime
# rather than fail - a real loss of coverage, stated as such. They return here
# the moment their upstreams raise the ceiling.
# NetBox 4.7 boots netbox-dlm, netbox-peering-manager and netbox-validity too.
import os

PLUGINS = [
    "netbox_branching",
    "netbox_routing",
    "forward_netbox",
]
if os.environ.get("NETBOX_VER", "").startswith("v4.7."):
    PLUGINS[1:1] = ["netbox_dlm", "netbox_peering_manager", "validity"]

PLUGINS_CONFIG = {  # type: ignore
    "forward_netbox": {
        "enable_bgp_sync": True,
    },
}
