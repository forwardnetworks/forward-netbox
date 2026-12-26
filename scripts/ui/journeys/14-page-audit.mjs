// Every plugin page reachable from the menu: axe at 1440 px, sideways scroll at 390 px.
//
// audit-baseline.json lists what NetBox's own templates still fail. It may only
// shrink: an entry that no longer happens fails the journey until it is removed.
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { h } from "../lib.mjs";

const SEEDS = [
  "source", "sync", "ingestion", "ingestion-issue", "validation-run", "drift-policy",
  "nqe-map", "change", "change-policy", "change-validation-policy",
  "change-validation-run", "device-analysis",
// Add pages are reached through the menu links, so only the models that have one.
].map((name) => `/plugins/forward/${name}/`);
// Not pages: these answer with a file.
const SKIP = /delete|logout|bundle|export|download|\.json|\.csv|source-health|data-file-health|query-drift/;
const shape = (p) => p.replace(/\/\d+(?=\/|$)/g, "/N");

export default {
  id: "page-audit",
  title: "every plugin page passes axe and fits a phone",
  async run({ evidence }) {
    const axe = readFileSync(path.join(h.repoRoot, "node_modules/axe-core/axe.min.js"), "utf8");
    const baseline = JSON.parse(readFileSync(path.join(h.repoRoot, "scripts/ui/audit-baseline.json"), "utf8"));
    const usedRules = new Set();
    const usedOverflow = new Set();
    const queue = [...SEEDS];
    const seen = new Set();
    const failures = [];
    const report = [];
    while (queue.length) {
      const target = queue.shift();
      const key = shape(target);
      if (seen.has(key)) continue;
      seen.add(key);
      h.browser(["set", "viewport", "1440", "1000"]);
      h.open(h.baseURL + target);
      await h.sleep(700);
      h.assert(
        !h.evaluate(`document.documentElement.dataset.netboxUrlName === "login"`),
        `not signed in at ${target}`,
      );
      h.assert(
        !h.evaluate(`/Server Error|Page Not Found|Access Denied/.test(document.title)`),
        `error page at ${target}`,
      );
      // Collapsed detail is checked too, for accessibility and for width.
      h.evaluate(`document.querySelectorAll("details").forEach((d) => { d.open = true; })`);
      execFileSync(path.join(h.repoRoot, "node_modules/.bin/agent-browser"), ["eval", "--stdin"], {
        input: axe + "\n;true",
        env: { ...process.env, AGENT_BROWSER_SESSION: h.sessionName },
        stdio: ["pipe", "ignore", "pipe"],
      });
      const info = JSON.parse(h.evaluate(`axe.run(document).then((r) => JSON.stringify({
        violations: r.violations.map((v) => ({ id: v.id, html: v.nodes.map((n) => n.html) })),
        links: [...document.querySelectorAll("a[href^='/plugins/forward/']")].map((a) => a.getAttribute("href").split(/[?#]/)[0]),
      }))`));
      queue.push(...info.links.filter((link) => !SKIP.test(link)));
      for (const violation of info.violations) {
        const allowed = baseline.rules[violation.id];
        for (const html of violation.html) {
          if (allowed && new RegExp(allowed).test(html)) usedRules.add(violation.id);
          else failures.push(`${key}: ${violation.id}: ${html.slice(0, 160)}`);
        }
      }
      h.browser(["set", "viewport", "390", "900"]);
      await h.sleep(250);
      const overflow = h.evaluate("document.documentElement.scrollWidth - document.documentElement.clientWidth");
      if (overflow > 0) {
        if (baseline.overflow390.includes(key)) usedOverflow.add(key);
        else failures.push(`${key}: scrolls sideways by ${overflow}px at 390px`);
      }
      report.push({ path: key, overflow, rules: info.violations.map((v) => v.id) });
      writeFileSync(path.join(h.artifactDir, "page-audit.json"), JSON.stringify({ report, failures }, null, 1));
    }
    for (const rule of Object.keys(baseline.rules)) {
      if (!usedRules.has(rule)) failures.push(`baseline rule no longer needed: ${rule}`);
    }
    for (const page of baseline.overflow390) {
      if (!usedOverflow.has(page)) failures.push(`baseline overflow no longer needed: ${page}`);
    }
    writeFileSync(path.join(h.artifactDir, "page-audit.json"), JSON.stringify({ report, failures }, null, 1));
    h.assert(seen.size >= SEEDS.length, "the crawl visited fewer pages than it was seeded with");
    h.assert(!failures.length, `${failures.length} page audit failures:\n${failures.slice(0, 30).join("\n")}`);
    evidence.checks.push(`${seen.size} plugin pages pass axe and fit 390px, apart from the NetBox baseline`);
  },
};
