# datahike-migration

CLI and library for inspecting Datahike SQLite3 databases, deriving their
connection configs, and exporting/importing data across arbitrary Datahike
configurations.

## CLI Workflow

```bash
# 1) Extract config from source SQLite DB to EDN
clojure -M -m datahike-migration.core extract-config data.sqlite src-config.edn

# 2) Export data using that config EDN (add --history for full history)
clojure -M -m datahike-migration.core export src-config.edn export.edn.gz

# 3) Create or extract target-config.edn, then import
clojure -M -m datahike-migration.core import target-config.edn export.edn.gz

# 4) Run storage GC and SQLite vacuum
clojure -M -m datahike-migration.core gc target-config.edn
```

Options:
- `extract-config`: `--table <name>`, `--branch <kw>`
- `export`: `--history`
- `import`: `--batch-size <n>`, `--no-schema`
- `gc`: `--no-vacuum`

## Testing

```bash
clojure -T:build test
```
