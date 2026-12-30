import fs from "node:fs";
import path from "node:path";

const PLATFORM_MAP = {
  "linux-x64": { os: "linux", cpu: "x64", bin: "pgsim" },
  "linux-arm64": { os: "linux", cpu: "arm64", bin: "pgsim" },
  "darwin-x64": { os: "darwin", cpu: "x64", bin: "pgsim" },
  "darwin-arm64": { os: "darwin", cpu: "arm64", bin: "pgsim" },
  "win32-x64": { os: "win32", cpu: "x64", bin: "pgsim.exe" },
  "win32-arm64": { os: "win32", cpu: "arm64", bin: "pgsim.exe" },
};

const DEFAULT_PUBLISHED_PLATFORMS = [
  "linux-x64",
  "linux-arm64",
  "darwin-x64",
  "darwin-arm64",
];

const SEMVER_RE = /^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;
const REPO_ROOT = path.resolve(import.meta.dirname, "..", "..", "..");
const DEFAULT_SDK_PACKAGE_JSON = path.resolve(import.meta.dirname, "..", "package.json");

function usage(message) {
  if (message) {
    console.error(`error: ${message}`);
  }
  console.error(
    [
      "Usage:",
      "  node scripts/pack-platform-cli.mjs --platform <os> --arch <arch> --binary <path> --version <ver> --out <dir>",
      "  node scripts/pack-platform-cli.mjs --inject-optional-deps <ver> [--package-json <path>] [--platforms <p1,p2,...>]",
    ].join("\n"),
  );
  process.exit(1);
}

function parseArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (!arg.startsWith("--")) {
      usage(`unexpected argument: ${arg}`);
    }
    const key = arg.slice(2);
    const val = argv[i + 1];
    if (val === undefined || val.startsWith("--")) {
      usage(`missing value for --${key}`);
    }
    opts[key] = val;
    i += 1;
  }

  return opts;
}

function assertVersion(raw) {
  if (typeof raw !== "string" || !SEMVER_RE.test(raw)) {
    usage(`invalid semver version: ${String(raw)}`);
  }

  return raw;
}

function injectOptionalDeps(opts) {
  const version = assertVersion(opts["inject-optional-deps"]);
  const pkgPath = path.resolve(opts["package-json"] ?? DEFAULT_SDK_PACKAGE_JSON);
  const rawPlatforms = opts.platforms
    ? opts.platforms
        .split(",")
        .map((p) => p.trim())
        .filter(Boolean)
    : DEFAULT_PUBLISHED_PLATFORMS;

  if (rawPlatforms.length === 0) {
    usage("--platforms must not be empty");
  }

  const optionalDependencies = {};
  for (const key of rawPlatforms) {
    if (!(key in PLATFORM_MAP)) {
      usage(`unsupported platform key: ${key}`);
    }
    optionalDependencies[`@pgsim/cli-${key}`] = version;
  }

  const pkg = JSON.parse(fs.readFileSync(pkgPath, "utf8"));
  pkg.optionalDependencies = {
    ...(pkg.optionalDependencies ?? {}),
    ...optionalDependencies,
  };
  fs.writeFileSync(pkgPath, `${JSON.stringify(pkg, null, 2)}\n`, "utf8");
  console.log(`Injected optionalDependencies (${rawPlatforms.length}) into ${pkgPath}`);
}

function assemblePlatformPackage(opts) {
  const platform = opts.platform;
  const arch = opts.arch;
  const binary = opts.binary;
  const version = assertVersion(opts.version);
  const outDir = opts.out;

  if (!platform || !arch || !binary || !outDir) {
    usage("missing one of required flags: --platform, --arch, --binary, --version, --out");
  }

  const key = `${platform}-${arch}`;
  const spec = PLATFORM_MAP[key];
  if (!spec) {
    usage(`unsupported platform/arch: ${key}`);
  }

  const binPath = path.resolve(binary);
  if (!fs.existsSync(binPath) || !fs.statSync(binPath).isFile()) {
    usage(`binary file not found: ${binPath}`);
  }

  const absOut = path.resolve(outDir);
  const absBinDir = path.join(absOut, "bin");
  fs.rmSync(absOut, { recursive: true, force: true });
  fs.mkdirSync(absBinDir, { recursive: true });

  const destBin = path.join(absBinDir, spec.bin);
  fs.copyFileSync(binPath, destBin);
  if (spec.os !== "win32") {
    fs.chmodSync(destBin, 0o755);
  }

  for (const lic of ["LICENSE-APACHE", "LICENSE-MIT"]) {
    const src = path.join(REPO_ROOT, lic);
    if (!fs.existsSync(src)) {
      usage(`missing root license file: ${src}`);
    }
    fs.copyFileSync(src, path.join(absOut, lic));
  }

  const pkgName = `@pgsim/cli-${key}`;
  const readme = [
    `# ${pkgName}`,
    "",
    `Prebuilt \`pgsim\` CLI binary (${key}) for \`@pgsim/sdk\`.`,
    "",
  ].join("\n");
  fs.writeFileSync(path.join(absOut, "README.md"), readme, "utf8");

  const pkgJson = {
    name: pkgName,
    version,
    description: `Prebuilt pgsim CLI binary for ${key}`,
    os: [spec.os],
    cpu: [spec.cpu],
    bin: {
      pgsim: `bin/${spec.bin}`,
    },
    exports: {
      [`./bin/${spec.bin}`]: `./bin/${spec.bin}`,
    },
    files: ["bin", "README.md", "LICENSE-APACHE", "LICENSE-MIT"],
    repository: {
      type: "git",
      url: "git+https://github.com/binkynz/pgsim.git",
    },
    homepage: "https://github.com/binkynz/pgsim#readme",
    bugs: {
      url: "https://github.com/binkynz/pgsim/issues",
    },
    publishConfig: {
      access: "public",
    },
    license: "MIT OR Apache-2.0",
  };
  fs.writeFileSync(
    path.join(absOut, "package.json"),
    `${JSON.stringify(pkgJson, null, 2)}\n`,
    "utf8",
  );
  console.log(`Assembled ${pkgName}@${version} in ${absOut}`);
}

const opts = parseArgs(process.argv.slice(2));
if ("inject-optional-deps" in opts) {
  injectOptionalDeps(opts);
} else {
  assemblePlatformPackage(opts);
}
