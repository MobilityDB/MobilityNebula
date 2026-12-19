# MobilityNebula generation

The MEOS plugin of MobilityNebula (`nes-plugins/MEOS/`) is a projection of the MEOS-API catalog
(`meos-idl.json`) of the MobilityDB commit `nes-plugins/MEOS/MEOS_COMMIT` names. This document states
the rule every MobilityDB binding follows, as MobilityDB's `doc/contributing/generation/BINDINGS.md`
writes it, and how MobilityNebula meets each part of it.

## The generator

`tools/codegen/codegen_nebula_sql.py` writes the plugin's SQL surface from the catalog, as JMEOS's
`SqlModel` writes Flink's and Spark's: the MEOS data types (`DataTypes/MeosDataTypes.cpp`), one SQL
function per SQL name with its overloads (`Functions/MeosLogicalFunctions.cpp`), their kernels
(`Functions/MeosKernels*.cpp`) and the aggregates (`Aggregations/MeosAggregations.cpp`,
`MeosAggregationKernels.cpp`). It formats the C++ it writes with clang-format 22, as
`scripts/format.sh` does.

## The rule, part by part

1. **A binding binds every catalog function of an enabled family.** The plugin keeps no list of
   headers or families: a function enters the SQL surface by what the catalog states of it, so a new
   family reaches it with the next catalog. No build option drops a family.
2. **A binding has two layers.** The plugin calls MEOS's C API directly, and its user-facing layer is
   the SQL surface: a function enters it when the catalog gives it an SQL name (`sqlfn`) and does not
   flag it `sqlfnBackingOnly`, `internal` (`api`) or `vendored`. It leaves out every internal function,
   the `meos_internal` group among them.
3. **A function is declared from its catalog signature.** MobilityNebula departs from this part. Each
   SQL overload and kernel is written from the catalog signature, but a kernel calls MEOS through the
   prototype of the header it includes, by the catalog's `file`; the catalog's `include` field, the
   header's path under the install directory, is not read.
4. **A binding generates from the catalog of the MEOS it builds against.** `MEOS_COMMIT` names one
   MobilityDB commit. CI's Generators job derives the catalog at that commit through MEOS-API's
   `provision-meos` action with `build-libmeos: "true"`, regenerates the plugin and fails when it
   differs from the committed one; the container build links the libmeos of the same commit.
5. **A binding's object layer is generated from the catalog's object model.** An SQL engine has no
   object layer: the catalog's object model does not apply to the plugin.

## What is written by hand

The plugin's runtime and registration (`MeosLogicalRegistration.cpp`, `MeosPhysicalRegistration.cpp`,
`include/MeosKernelRuntime.hpp`, `include/MeosAggregateRuntime.hpp`, `include/MeosRegistration.hpp`),
the logical and physical MEOS functions and aggregations they instantiate, and `MEOSWrapper.cpp`.
MobilityNebula's own version functions, which the catalog does not state, are generated from the
binding's name: `codegen_nebula_sql.py` writes `Functions/MobilityNebulaFunctions.cpp` and
`Functions/MobilityNebulaKernels.cpp` from the templates of `tools/codegen/templates`.

## What is open

- Rule 3: a kernel includes a header, by its `include` path, only for the types it defines, and
  declares the prototype it calls from the catalog signature.
