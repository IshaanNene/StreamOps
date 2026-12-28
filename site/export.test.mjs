// Checks the built pages in out/. Run `pnpm build` first.
import assert from "node:assert/strict";
import { existsSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

const out = join(import.meta.dirname, "out");
const pages = ["/", "/pricing/", "/byoc/", "/integrations/"];
const html = Object.fromEntries(pages.map((p) => [p, readFileSync(join(out, p, "index.html"), "utf8")]));
const all = (text, pattern) => [...text.matchAll(pattern)].map((m) => m[1]);
const text = (page) => html[page].replace(/<script[\s\S]*?<\/script>/g, "").replace(/<[^>]+>/g, " ");

test("every page has one heading, a title and a description", () => {
  const titles = pages.map((p) => {
    assert.equal(all(html[p], /<(h1)[\s>]/g).length, 1, `${p} headings`);
    assert.match(html[p], /<meta name="description" content="[^"]{20,}"/, `${p} description`);
    assert.match(html[p], /<html[^>]* lang="en"/, `${p} language`);
    return all(html[p], /<title>([^<]+)<\/title>/g)[0];
  });
  assert.equal(new Set(titles).size, pages.length, `titles: ${titles}`);
});

test("every link inside the site leads somewhere", () => {
  for (const page of pages) {
    for (const link of all(html[page], /<a [^>]*href="([^"]+)"/g)) {
      const url = new URL(link, `http://site${page}`);
      if (url.host !== "site") {
        assert.equal(url.protocol, "https:", `${page} links to ${link}`);
        continue;
      }
      const target = html[url.pathname];
      assert.ok(target, `${page} links to ${link}, which is not a page`);
      if (url.hash) assert.ok(target.includes(`id="${url.hash.slice(1)}"`), `${page} links to ${link}, which has no such section`);
    }
  }
});

test("every image, script and style exists", () => {
  for (const page of pages) {
    const files = [...all(html[page], /<(?:img|script) [^>]*src="(\/[^"]+)"/g), ...all(html[page], /<link [^>]*href="(\/[^"]+\.(?:css|svg|woff2))[?"]/g)];
    assert.ok(files.length > 0);
    for (const f of files) {
      const path = join(out, f.split("?")[0]);
      assert.ok(existsSync(path) && statSync(path).size > 0, `${page} needs ${f}`);
    }
    for (const img of all(html[page], /(<img [^>]*>)/g)) assert.match(img, /alt="[^"]+"/, `${page}: ${img}`);
  }
});

// The site describes plans as well as what is built, so the two must stay apart.
test("plans are not presented as finished", () => {
  assert.match(text("/pricing/"), /planned|proposed|proposal/i);
  assert.match(text("/byoc/"), /planned|not built|design/i);
  const integrations = text("/integrations/");
  for (const stage of ["Built", "Same protocol, untested", "Planned"]) assert.ok(integrations.includes(stage), stage);
});
