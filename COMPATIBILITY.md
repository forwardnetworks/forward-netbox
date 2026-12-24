# Compatibility

Which NetBox and `netbox-branching` versions each plugin release runs on. NetBox
refuses to load a release outside its declared minimum and maximum, and the plugin
refuses to start on another `netbox-branching` series.

| Plugin release | Minimum NetBox | Maximum NetBox | `netbox-branching` | Tested on |
| --- | --- | --- | --- | --- |
| `26.12.0` (release candidate) | `4.7.0` | `4.8.99` | `1.2.x` on 4.7, `1.3.x` on 4.8 | NetBox `4.8.0-beta1` with `netbox-branching` `1.3.0b1`; NetBox `4.7.4` with `netbox-branching` `1.2.3` |
| `3.0.0` to `3.0.19` | `4.7.0` | `4.7.99` | `1.2.x` | see the release history |

`3.0.18` is withdrawn: do not use it. Releases before `3.0.0` and per-release
notes are in the [release history](README.md#release-compatibility).
