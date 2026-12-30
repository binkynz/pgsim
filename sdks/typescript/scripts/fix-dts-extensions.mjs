import fs from "node:fs";
import path from "node:path";

const distDir = path.resolve(import.meta.dirname, "..", "dist");
const relativeTsImport = /(from\s+["']\.\/[^"']+)\.ts(["'])/g;
const disposableRef = '/// <reference lib="esnext.disposable" />';

for (const entry of fs.readdirSync(distDir)) {
  if (!entry.endsWith(".d.ts")) {
    continue;
  }
  const filePath = path.join(distDir, entry);
  const original = fs.readFileSync(filePath, "utf8");
  let rewritten = original.replace(relativeTsImport, "$1.js$2");

  const needsDisposableRef =
    rewritten.includes("[Symbol.asyncDispose]") && !rewritten.startsWith(disposableRef);
  if (needsDisposableRef) {
    rewritten = `${disposableRef}\n${rewritten}`;
    const mapPath = `${filePath}.map`;
    if (fs.existsSync(mapPath)) {
      const map = JSON.parse(fs.readFileSync(mapPath, "utf8"));
      if (typeof map.mappings === "string") {
        map.mappings = `;${map.mappings}`;
        fs.writeFileSync(mapPath, JSON.stringify(map));
      }
    }
  }

  if (rewritten !== original) {
    fs.writeFileSync(filePath, rewritten, "utf8");
  }
}
