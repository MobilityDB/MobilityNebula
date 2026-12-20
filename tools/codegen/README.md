# tools/codegen — the MEOS plugin of NebulaStream, generated from the MEOS catalog

This directory holds the generator of `nes-plugins/MEOS`, the MEOS data types and functions of
MobilityNebula, and the check that keeps the generator free of MEOS facts of its own.

## Pipeline overview

```
MEOS headers (MEOS_COMMIT)
        │
        ▼
  MEOS-API run.py              # libclang-based extractor (lives in MEOS-API repo)
        │  produces meos-idl.json (name + signature authority; NOT committed here)
        ▼
  check_no_hand_meos_facts.py  # no generator table states a fact the catalog states
        ▼
  codegen_nebula_sql.py        # the plugin, read through JMEOS's SQL model (jmeos/)
        │  --output-root <MobilityNebula-root>
        │
        ├── nes-plugins/MEOS/DataTypes/MeosDataTypes.cpp   one extension type per MEOS SQL type
        ├── nes-plugins/MEOS/Functions/                    the logical functions by SQL name and their kernels
        ├── nes-plugins/MEOS/Aggregations/                 the aggregates and their operations
        ├── each directory's CMakeLists.txt                its sources
        └── tools/codegen/coverage-ledger.txt              what the plugin does with every catalog entry
```

The plugin registers the generated tables with the plugin loader
(`nes-plugins/MEOS/MeosLogicalRegistration.cpp`, `MeosPhysicalRegistration.cpp`).

## Regenerating the IDL

`tools/refresh-from-master.sh` derives the catalog of the commit `nes-plugins/MEOS/MEOS_COMMIT`
names and stages it at `tools/codegen/meos-idl.json` (`CATALOG_DEST` in `tools/refresh.conf`,
git-ignored), where the generator and the check read it; `--catalog` names another one.

## Checking the generator tables

```bash
python3 tools/codegen/check_no_hand_meos_facts.py
```

A module-level table of a generator may hold the facts of NebulaStream (how a C type crosses a
kernel, which data type carries a SQL scalar) and no fact the catalog states. Each table it
holds is named in the check's `OWNED` with the reason it belongs to NebulaStream.

## MEOS data types and functions (codegen_nebula_sql.py)

`codegen_nebula_sql.py` generates the MobilityNebula SQL surface the way MobilityFlink and
MobilitySpark are generated: it reads the catalog through the model of JMEOS's
`codegen_jvm.py`, vendored unchanged in `jmeos/`. It emits one data type per MEOS SQL type
(`TGEOMPOINT`, `TFLOAT`, `STBOX`, ...), a type over `VARSIZED`
(`nes-data-types/include/DataTypes/ExtensionType.hpp`) whose bytes are the value's memory image
where the catalog states one for its C type, else the form its codec writes, as Flink carries
it. A source reads, and a sink writes, the form the codec writes: the upper-case hex of the WKB
for a byte codec, the codec's string otherwise.

```bash
python3 tools/codegen/codegen_nebula_sql.py --output-root .
```

It writes `nes-plugins/MEOS/DataTypes/MeosDataTypes.cpp`, the logical functions and kernels of
`nes-plugins/MEOS/Functions/`, and the `CMakeLists.txt` registering them; each type is registered
in the DataType registry under its catalog name in upper case, and a schema names it regardless
of case (`trip TGEOMPOINT`, `speed tfloat`).

It also writes `tools/codegen/coverage-ledger.txt`: one line for every public function of the
catalog, every SQL signature of it, every composition and every aggregate, stating `generated` or
the reason the plugin leaves it out. `pr_code.yml` regenerates the plugin and the ledger from the
catalog of `MEOS_COMMIT` and compares them with the committed ones, so a function the catalog
gains, or one the plugin drops, changes the ledger and fails the check until the ledger is
committed.

## Local compile check

`build_local.sh` drives the NebulaStream dev image build for the three
operator/parser libraries without requiring a host C++23 toolchain.
It temporarily disables the optional MQTT plugins (absent in the dev image)
and restores `nes-plugins/CMakeLists.txt` on exit via a `trap`.

```bash
tools/codegen/build_local.sh                         # default: nes-physical-operators nes-logical-operators nes-sql-parser
NES_DEV_IMAGE=localhost/nes-development:my-tag \
    BUILD_DIR=build-custom \
    tools/codegen/build_local.sh nes-physical-operators
```
