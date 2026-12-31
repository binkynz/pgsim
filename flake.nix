{
  description = "pgsim development shells, PostgreSQL helpers, and CLI package";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    { nixpkgs, rust-overlay, ... }:
    let
      # x86_64-darwin is omitted because Nixpkgs 26.11 dropped support for it.
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      forAll =
        f:
        nixpkgs.lib.genAttrs systems (
          system:
          f (
            import nixpkgs {
              inherit system;
              overlays = [ rust-overlay.overlays.default ];
            }
          )
        );

      workspaceToml = builtins.fromTOML (builtins.readFile ./Cargo.toml);
    in
    {
      devShells = forAll (
        pkgs:
        let
          rustStable = pkgs.rust-bin.stable.latest.minimal.override {
            extensions = [
              "clippy"
              "rust-src"
              "rust-analyzer"
            ];
          };
          # This devShell uses rust-overlay directly instead of rustup, so run
          # `cargo fmt --all -- --check` here (which invokes the nightly rustfmt
          # below with no PATH collision). `cargo +nightly fmt` is rustup-only.
          rustfmtNightly = pkgs.rust-bin.nightly.latest.rustfmt;

          mkPgShell =
            name: pg:
            let
              pg-up = pkgs.writeShellApplication {
                name = "pg-up";
                runtimeInputs = [ pg ];
                text = ''
                  dir="''${PGSIM_PG_DIR:-$PWD/.pg}"
                  port="''${PGSIM_PG_PORT:-54319}"

                  if [[ ! "$port" =~ ^[1-9][0-9]{0,4}$ ]] || [ "$port" -gt 65535 ]; then
                    echo "error: PGSIM_PG_PORT must be a numeric port between 1 and 65535, got '$port'" >&2
                    exit 1
                  fi

                  if [ ! -d "$dir/data" ]; then
                    mkdir -p "$dir"
                    initdb -D "$dir/data" -U postgres --auth=trust --no-locale -E UTF8 >/dev/null
                  fi

                  if pg_ctl -D "$dir/data" status >/dev/null 2>&1; then
                    active_port="$port"
                    if [ -r "$dir/data/postmaster.pid" ]; then
                      mapfile -t -n 4 pid_lines < "$dir/data/postmaster.pid"
                      pid_port="''${pid_lines[3]:-}"
                      if [[ "$pid_port" =~ ^[1-9][0-9]{0,4}$ ]] && [ "$pid_port" -le 65535 ]; then
                        active_port="$pid_port"
                      fi
                    fi
                    echo "PostgreSQL already running in $dir"
                    echo "DATABASE_URL=postgres://postgres@127.0.0.1:$active_port/postgres"
                    exit 0
                  fi

                  # Escape single quotes for the shell invocation inside pg_ctl -o.
                  escaped_dir="''${dir//\'/\'\\\'\'}"
                  pg_opts="-k '$escaped_dir' -c listen_addresses=127.0.0.1 -p '$port'"
                  pg_opts="$pg_opts -c autovacuum=off"
                  pg_opts="$pg_opts -c max_parallel_workers_per_gather=0"
                  pg_opts="$pg_opts -c deadlock_timeout=30ms"
                  pg_opts="$pg_opts -c fsync=off"
                  pg_opts="$pg_opts -c synchronous_commit=off"
                  pg_opts="$pg_opts -c full_page_writes=off"
                  pg_opts="$pg_opts -c max_connections=200"

                  pg_ctl -D "$dir/data" -l "$dir/log" -w start -o "$pg_opts"
                  echo "PostgreSQL ${pg.version} running in $dir"
                  echo "DATABASE_URL=postgres://postgres@127.0.0.1:$port/postgres"
                '';
              };

              pg-down = pkgs.writeShellApplication {
                name = "pg-down";
                runtimeInputs = [ pg ];
                text = ''
                  dir="''${PGSIM_PG_DIR:-$PWD/.pg}"

                  if [ -d "$dir/data" ] && pg_ctl -D "$dir/data" status >/dev/null 2>&1; then
                    pg_ctl -D "$dir/data" -m fast stop
                  fi

                  if [ "''${1:-}" = "--clean" ]; then
                    case "$dir" in
                      "" | "/" | "." | "..")
                        echo "error: refusing to remove unsafe PGSIM_PG_DIR='$dir'" >&2
                        exit 1
                        ;;
                    esac

                    if [ -d "$dir/data" ] && pg_ctl -D "$dir/data" status >/dev/null 2>&1; then
                      echo "error: PostgreSQL is still running in $dir; refusing to remove" >&2
                      exit 1
                    fi

                    if [ -e "$dir" ] || [ -L "$dir" ]; then
                      resolved_dir="$(cd -- "$dir" 2>/dev/null && pwd -P || true)"
                      if [ "$resolved_dir" = "/" ] || { [ -n "''${HOME:-}" ] && [ "$resolved_dir" = "$HOME" ]; }; then
                        echo "error: refusing to remove unsafe PGSIM_PG_DIR='$dir' (resolves to '$resolved_dir')" >&2
                        exit 1
                      fi
                      rm -rf -- "$dir"
                    fi
                  fi
                '';
              };
            in
            pkgs.mkShell {
              inherit name;
              packages = [
                pg
                pg-up
                pg-down
                rustfmtNightly
                rustStable
                pkgs.cargo-deny
                pkgs.cargo-nextest
                pkgs.jq
                (pkgs.python3.withPackages (ps: [ ps.psycopg ]))
                pkgs.nodejs_22
                pkgs.go
                pkgs.git
                pkgs.pkg-config
              ];
            };

          pg18 = mkPgShell "pgsim-pg18" pkgs.postgresql_18;
        in
        {
          default = pg18;
          inherit pg18;
          pg17 = mkPgShell "pgsim-pg17" pkgs.postgresql_17;
          pg16 = mkPgShell "pgsim-pg16" pkgs.postgresql_16;
        }
      );

      packages = forAll (
        pkgs:
        let
          inherit (pkgs) lib;
          rustStable = pkgs.rust-bin.stable.latest.minimal;
          rustPlatform = pkgs.makeRustPlatform {
            cargo = rustStable;
            rustc = rustStable;
          };

          pgsim-cli = rustPlatform.buildRustPackage {
            pname = "pgsim-cli";
            version = workspaceToml.workspace.package.version;

            src = lib.fileset.toSource {
              root = ./.;
              fileset = lib.fileset.unions [
                ./Cargo.toml
                ./Cargo.lock
                ./crates
                ./examples/rust
              ];
            };

            cargoLock.lockFile = ./Cargo.lock;
            cargoBuildFlags = [
              "-p"
              "pgsim-cli"
            ];
            doCheck = false;

            meta = {
              description = "CLI for pgsim proxy, replay, inspect, diff, sweep, shrink, explore, and fuzz";
              mainProgram = "pgsim";
            };
          };
        in
        {
          default = pgsim-cli;
          inherit pgsim-cli;
        }
      );

      formatter = forAll (pkgs: pkgs.nixfmt);
    };
}
