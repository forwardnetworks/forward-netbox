# Site Mapping Rules

Forward knows a device by its **location**. NetBox sites are often coarser: one data
centre can be dozens of Forward locations (halls, fabrics, zones). **By default a
device's NetBox site is its Forward location**, so the sync creates one NetBox site
per Forward location. Site mapping rules are how you change that, in the Forward
source settings, without writing anything in Forward.

## The rules

On the Forward source, the **Site mapping rules** field is a table: one row per rule, with a
kind (location or tag), a Forward tag dropdown or a location field, and a NetBox site field
that suggests the sites you already have. **Add row** adds one; the order is the precedence.
**Edit as text** switches to the plain box, one rule per line, which is also what a browser
without scripts shows:

```text
location HQ_* -> hq-campus
location Annex_Lab -> annex
tag Prod_Core -> core
```

| Rule | Matches a device when |
| --- | --- |
| `location <pattern> -> <site>` | its Forward location matches the pattern, ignoring case |
| `tag <tag> -> <site>` | it carries that Forward tag, exactly |

- A location pattern is a glob: `*` matches any run of characters, `?` one character
  and `[12]` one of the listed characters. A pattern of just `*` is refused, since it
  would put every device in one site.
- A tag is chosen from a dropdown filled from Forward's own tag list (the field's
  **Add a rule** builder; save the source first so it knows which network to ask).
  The textarea also accepts a tag typed by hand.
- A location pattern is typed, with Forward's location names offered as suggestions
  as you type (the same builder; they are only suggestions, since a rule is a
  pattern such as `HQ_*`, not one location).
- The site is the NetBox site name. It is lowercased and slugged like every site
  name the sync creates.
- At most 100 rules. The same location pattern or tag twice, and two site names that
  make the same slug, are refused when you save.

## Which rule wins

For each device the first match wins:

1. A `NetBox_Site_<name>` tag on the device (see [Site Tag Override](site-tag-override.md)).
2. The first rule that matches, top to bottom.
3. The device's Forward location, as before.

A device that matches nothing keeps its location, so adding a rule never moves a
device it does not match. The map of devices, VLANs, locations and SNMP endpoints all
follow the same order.

## Before you save

**Publish the bundled queries first.** The rules reach the queries that name a site
(devices, VLANs and locations). A query published to your Forward organization before
this feature does not take them. With no rules set that does not matter: the sync
runs it as it always did. With rules set, nothing is applied for that run, and the
sync says which map: if the plugin can see the query is out of date it stops before
fetching, and if only Forward's own rejection shows it, the run is blocked from
merging. The devices are never quietly placed by their Forward location instead.
Forward NQE Maps -> **Publish Bundled Queries**, then refresh the query IDs. Health's
query drift section lists a published query that is missing the `site_rules`
parameter.

A map that runs your own query instead of the bundled one takes the rules only if
the query declares a `site_rules` parameter in its `@query` line **and** the map is
saved with a `site_rules` parameter (value `[]`; the plugin fills it in). Without both,
the sync stops before fetching, and Health's **Site rules** check names the model.

## Check them on the Scope page

Scope Reconciliation shows a **Site Mapping Rules** card after the next Refresh: how
many devices each rule places, how many carry a `NetBox_Site_` tag, and how many stay
at their Forward location. A rule that places no device is flagged: usually a
misspelt pattern, or a Forward tag no device carries.

The support bundle carries the same figures under the same labels, as counts: each
rule's position, kind and device count. The patterns and site names are not exported.

## What a change does

Devices move to the new site on the next sync, and each moved device's interfaces are
re-applied so their untagged VLANs point at the new site's VLANs, as for a
`NetBox_Site_` tag. A sync that moves devices fetches the full inventory: the
incremental diff is not used while rules are set, because its queries cannot carry
them.

- The sync never renames a site it matched, and never deletes a site another system
  created or one that something still references.
- The sites a move empties stay in NetBox, with what still points at them. See
  "Objects that do not follow a move" and "Empty an old site" below.
- Changing the rules is a change of scope: the first sync after takes a full pass
  rather than an incremental one.
- Removing every rule puts devices back at their Forward location on the next sync.
- Two Forward sources that cover the same devices with different rules would move
  them back and forth on every run. Give a device one source.

## Objects that do not follow a move

A device moves to its new site. These do not follow it, and stay on the old site:

- **VLANs.** A VLAN is identified by its site and number, so the new site gets its own
  VLANs and the old ones stay.
- **Prefixes.** The sync writes a prefix's network, VRF and status only. It never moves
  a prefix or changes the site or VLAN a prefix points at; someone or something else set
  those.
- **Locations, racks, VLAN groups and change-policy rules** that name the old site.
- **Config contexts and change-validation policies** scoped to the old site. Deleting
  the site would take it out of their scope, and a scope left with no site applies to
  everything.
- **Journal entries, contacts, images, bookmarks and other records people attach** to
  the old site.

An old site cannot be deleted while any of these still points at it. Its change
history, its tags and NetBox's search index entries do not keep it.

## Empty an old site

1. Read the report of what a move left behind. It lists, for each site the newest stored
   Forward report does not name (the page says as of when), everything that still
   points at it, by kind, with a count and a link. The support bundle carries the same
   figures under the same labels. A site counts as named when the sync's device map
   puts a device there or a device's Forward location has its slug (as the sync makes
   it: lowercase, `&` as "and", every other run of characters outside a-z and 0-9 as
   one dash). These are the same sites **Prune orphans** keeps. A site that holds any
   NetBox device is still listed, with its devices, but nothing on it is ever removed,
   whatever Forward says (a device whose collection failed is not in the device map):
   the preview shows its VLANs as kept because the site holds a device. That stored report is the newest **Scope Reconciliation**
   result (Refresh on the Scope page, or the scope pass after a sync). A report stored
   before 3.1 does not carry those site lists, and one made while the device map could
   not be read from Forward is not trusted: the page then offers no site and asks you to
   run Scope Reconciliation again.
2. Press **Preview removable VLANs** and reload the page when the job finishes. The
   preview runs as a job: it asks Forward for its complete result and lists the VLANs on
   sites the newest stored Forward report leaves out. It offers only VLANs that a run of
   this sync created, that the complete current Forward result no longer has, that
   nothing in NetBox uses, and that your permissions let you delete. Every other VLAN
   you may see is kept, and the list gives the reason. An incomplete or empty Forward
   result offers nothing. A VLAN's search index entries, notifications, finished jobs,
   tags and change history do not count as uses; a bookmark, a subscription, a journal
   entry, a custom field that names it or a job still waiting to run does.
3. Confirm. This queues a removal job for that preview. It deletes only VLANs the
   preview listed that still pass every test at that moment: each is checked again,
   with its row locked, just before it is deleted, so a VLAN that has begun to be used
   since the preview, or whose site the stored Forward report names again, is kept with
   its reason. Each delete is recorded in NetBox's change log under your name. The
   removal is refused while a sync run or merge of this sync is queued or running, and
   when a run of this sync finished merging after the preview: preview again. Both jobs
   work in main, whatever branch you have selected. A sync run never starts them.
   The removal job saves the list of VLANs it has deleted as it goes (every 25). If the
   worker's job timeout (at least two hours) stops it, the job keeps that list, marks
   itself `stopped: job_timeout`, and the rest are left in place: preview and confirm
   again to continue.
   The removal reads the complete Forward result and the stored report's sites once,
   when the job starts. It is refused, deleting nothing, when a run of this sync
   finished merging after the preview or after the stored scope report was made:
   refresh Scope Reconciliation, preview and confirm again. If a run of this sync
   starts, or one of its merges finishes, after the removal started, it deletes nothing
   more: each VLAN not yet reached is kept with the reason that the sync ran after the
   removal started. A VLAN whose site has gained a device is kept too. On a sync that
   runs often, a preview goes stale at the next merge, so confirm soon after it.
   On an estate first loaded by the fast baseline load, the VLANs that load wrote carry
   no creation record (it writes in bulk, without NetBox's change log), so none of them
   is ever removable: the preview keeps each with
   the reason "no creation record". Remove those by hand once the report shows nothing
   uses them.
   Once a removal has acted on a preview (it finished, the job timeout stopped it, or it
   is still running), the page marks the preview **Used by removal job #N**, links that
   job, and no longer offers to delete its list: press **Preview removable VLANs** again
   for what is left. A removal that was refused did not use the preview, and the button
   stays.
   The support bundle carries the last completed preview (with `used_by_removal` when a
   removal used it), a preview still queued or running, and the last removal, under the page's labels: job ids, statuses, when each
   was made, the counts listed and kept, split by site id and by reason, and what the
   removal deleted, kept, refused or stopped on. No site or VLAN names.
4. Change the prefixes, locations, racks, VLAN groups, change-policy rules, config
   contexts, change-validation policies and records the report still lists by hand: the
   action removes none of them and cuts no link.
5. Run **Prune orphans** (dry run first). It uses the report's own check: it removes a
   site once the report lists nothing for it, and keeps every site the report lists.
   Prune computes Forward's sites live when it runs, while this page reads the stored
   report, so the two can differ until you refresh Scope Reconciliation.

## If a sync stops

The full message, with the map's name and what to do, is on the sync **job's page** in
NetBox (the job's log). The plugin's own Logs tab and the log export redact warning
text, because a map's name is your own word, so they show a second, shorter line for
each refusal that carries only the model, the reason label and what to do. The
support bundle shows the reason label.

| Message or reason label | Meaning | Fix |
| --- | --- | --- |
| `site-rules-require-diff`: "...need a full fetch ... `Require diff`" | The sync's diff fallback mode is `Require diff`, which refuses the full fetch that site rules need | Set the sync's diff fallback mode to `Allow full fallback`, or remove the rules |
| "The site rules saved on the Forward source are not valid" | Rules saved by hand (the REST API) that the form would have refused | Edit the source and correct the named rule |
| `site-rules-query-rejected`, `site-rules-query-not-declared`: "...rejected the site mapping rules" or "this query does not take them" | A query in your Forward organization predates the rules | Publish Bundled Queries, refresh the query IDs, or remove the rules |
| `site-rules-custom-map`: "...runs a custom query that does not take them" (and Health: "Site rules ... cannot apply them") | An enabled map for devices, sites or VLANs is your own query, which cannot take the rules | Enable the bundled map for that model, declare `site_rules` on your query and in the map's parameters, or remove the rules |

The validation page for the run gives the same advice for the cause it found.

## Upgrading

The parameter is new, so a Forward organization that runs the shipped queries needs
them published once. A source with no rules is unaffected by the upgrade, whether or
not the queries were republished, and its durable state is unchanged.
