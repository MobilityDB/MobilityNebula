#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Build a codegen_nebula.py descriptor from the MEOS catalog.

Reads the composed meos-idl.json, classifies each public function into a known
operator SHAPE, and emits the JSON descriptor that codegen_nebula.py consumes.

A SHAPE knows: the per-event SQL arg list, the `build_*` flag selecting the
physical-cpp template, the MEOS return marshaling, and the per-base-type input
ctor (tfloat_in / tint_in / ...). Adding a family = adding a classifier here;
the C++ templates live in codegen_nebula.py.

A slot's C type is read from the catalog's `canonical` spelling, a slot naming
a type of its own through `typedef` is classified by that name, and only a
signature whose types match a SHAPE is emitted. Functions that don't match any
SHAPE are reported, never silently dropped.

The comparison classifiers (cmp_scalar_tempfirst, cmp_scalar_scalarfirst,
cmp_two_temporal) derive the primary Nebula name and SQL token from the
catalog's sqlfn field.  For ever_eq_tfloat_float with sqlfn="eEq" this produces
nebula_name="EEqTfloatFloat" and sql_token="E_EQ_TFLOAT_FLOAT" as the canonical
primary, with alias_sql_token="EVER_EQ_TFLOAT_FLOAT" preserved as the keep-both
backward-compat alias.  A function with no sqlfn keeps the pascal(fn) /
fn.upper() naming with no alias emitted.

Usage:
  build_descriptor.py --catalog /path/to/meos-idl.json \\
                      --shapes cmp_scalar_tempfirst --out wave22.json
"""
import argparse
import collections
import json
import re
import sys
from pathlib import Path

# The licence preamble #write_ledger opens the ledger with: the hash form, license_text_cmake, of
# scripts/check_preamble.py, which requires it of every tracked .txt, .py and .sh, and which cannot be
# imported since it runs its check on import
LEDGER_PREAMBLE = """\
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""

# --- per-base-type input construction -------------------------------------
#
# Building a single-instant temporal value of type T needs its constructor and
# the C type of its base value, and the catalog states both.
# `<T>inst_make(value, TimestampTz)` takes the base value, so its FIRST parameter
# IS that C type — `tfloatinst_make` takes a double and `tintinst_make` an int.
# Reading them retires a table that named two temporal types where the catalog
# describes thirteen.
# SQL scalar -> the C++ spelling a stream field carries for its value. This is
# the binding's marshalling and not a MEOS fact; which C type each SQL scalar's
# value is, is the catalog's (#sql_scalar), so an `int32` slot (canonical
# `int32_t`, the element of `integer`) and a plain `int` slot reach the same
# spelling. Every shape reads it through scalar_cpp(), so no two shapes disagree
# on which operands exist.
SCALAR_CPP = {"integer": "int32_t", "bigint": "int64_t", "double precision": "double",
              "float": "double", "boolean": "bool"}

# A width no SQL scalar's value has, carried as itself: `uint64_t`, the width of
# the cells' own types (H3Index, Quadbin, S2CellId) and of the seed of an
# extended hash. A width absent from both tables, such as `int16_t` or `float`,
# has no stream spelling in this binding and the shape declines it.
UNSIGNED_CPP = {"uint64_t": "uint64_t"}

# Type of its own -> the C width its slots state (H3Index, Quadbin and S2CellId
# -> uint64_t), collected from every slot carrying `typedef`, filled by
# load_catalog().
_OWN_TYPES: dict = {}


def slot_type(slot):
    """The type a catalog slot (a param or a returnType) is classified by.

    It is the one reading of a slot that #load_catalog and #catalog_sigs share.
    The catalog's `canonical` spelling states the width as MEOS declares it, and
    `typedef` names a type of its own over that width, which replaces the bare
    width so a shape can tell an `H3Index` from any other `uint64_t`. Qualifiers
    are dropped, the `struct` tag of a structure is dropped so the structure is
    named, and the pointer depth is kept: `const struct Cbuffer *` -> `Cbuffer*`.

    A slot without `canonical` cannot be typed from the catalog, so the
    generator stops rather than guess its width from a header spelling.
    """
    if not slot:
        return ""
    if "canonical" not in slot:
        raise SystemExit(f"catalog slot {slot!r} carries no `canonical` type; "
                         "the generator needs a catalog that states every slot's C type")
    c = slot["canonical"].strip()
    stars = c.count("*")
    words = [w for w in c.replace("*", " ").split() if w not in ("const", "struct", "volatile")]
    if not words:
        return ""
    base = slot.get("typedef") or " ".join(words)
    return base + "*" * stars


def scalar_cpp(ctype):
    """The C++ spelling a stream field carries for the by-value type `ctype`.

    It is the lookup #scalar_base_input and every scalar shape share. A type of
    its own resolves through the width its slots state, so an `H3Index` operand
    is carried as the `uint64_t` it is. A name the catalog keeps, such as
    `TimestampTz` (its `typedefs` entry is int64_t), answers None: the stream
    carries an event time in its own epoch and unit, so an operand taken from a
    raw integer field would be a wrong instant, and every builder reaches a
    TimestampTz through `NES::MeosRuntime::timestamptz`.
    A type neither SCALAR_CPP nor UNSIGNED_CPP holds also answers None, and the
    shape declines.
    """
    width = _OWN_TYPES.get(ctype, ctype)
    return SCALAR_CPP.get(sql_scalar(width)) or UNSIGNED_CPP.get(width)


# SQL scalar -> the kind a generated operator answers it as. This is the
# binding's marshalling: the SQL scalars an operator's result is carried in.
SCALAR_KIND = {"integer": "int", "double precision": "double", "float": "double", "boolean": "bool"}

# By-value C type of a SQL scalar's value -> that SQL scalar, from the catalog's
# sqlTypes[<scalar>].element (`integer` is the int32_t of int32_in and
# int32_out), as codegen_nebula_sql.py reads the elements; filled by
# load_catalog().
_SQL_SCALAR_OF: dict = {}

# A plain C `int` is a count, an index or a flag rather than the value of a SQL
# type, so no sqlTypes element states it; the SQL surface passes and answers it
# as an integer.
_PLAIN_INT_SQL = "integer"


def sql_scalar(ctype):
    """The SQL scalar whose value the catalog states as the by-value C type
    `ctype`, a plain `int` being an integer, or None.

    It is the one reading of a scalar's SQL type, shared by #scalar_cpp for an
    operand, #return_kind for a result, and the arrays of codegen_nebula_sql.py
    (FunctionLayer.lays).
    """
    return _PLAIN_INT_SQL if ctype == "int" else _SQL_SCALAR_OF.get(ctype)


def return_kind(ctype):
    """The kind ("int", "double" or "bool") a by-value result of C type `ctype`
    answers, or None where this binding carries no such result.

    It is the one reading of a result's kind, shared by every scalar shape,
    _SCALAR_RET and _EXTRACT_KIND, as #scalar_cpp is the one reading of an
    operand's spelling: the SQL scalar #sql_scalar reads, carried as SCALAR_KIND
    says.
    """
    return SCALAR_KIND.get(sql_scalar(ctype))

# temporal type -> its catalog facts (base, bbox, number/spatial/linear flags),
# populated by load_catalog().
_TEMPORAL_TYPES: dict = {}


def base_input(temporal_type):
    """(constructor, base C type) for a temporal type, or None.

    None means the catalog does not describe the constructor, so a shape asking
    for this type declines rather than emitting a call to a constructor that may
    not exist.
    """
    name = f"{temporal_type}inst_make"
    ctor = (_CATALOG.get(name) or {}).get("params") or []
    if not ctor:
        return None
    return name, ctor[0]

# Catalog index populated by load_catalog(); maps fn-name -> the catalog facts a
# classifier may need: the canonical SQL name, and the header that declares the
# symbol. Indexing EVERY function, not only those carrying a sqlfn, is what lets
# a classifier ask the catalog where a symbol lives instead of keeping a
# hand-written map of its own.
_CATALOG: dict = {}


def load_catalog(path: str) -> None:
    """Index the composed meos-idl.json at *path* into _CATALOG.

    Every function is indexed. A missing sqlfn is recorded as empty rather than
    dropping the record, so a caller asking where a symbol is declared still
    gets an answer for a function that has no SQL name; the naming classifiers
    test the FIELD rather than the presence of the record. When --catalog is not
    supplied _CATALOG stays empty and the classifiers fall back to
    pascal(fn)/fn.upper() naming.
    """
    with open(path) as fh:
        data = json.load(fh)
    entries = data.get("functions", data) if isinstance(data, dict) else data
    for entry in entries:
        _CATALOG[entry["name"]] = {
            "sqlfn": entry.get("sqlfn") or "",
            "sqlop": entry.get("sqlop", ""),
            "file": entry.get("file") or "",
            # the C parameter types, so a caller can read a constructor's own
            # signature instead of restating what it takes
            "params": [slot_type(p) for p in (entry.get("params") or [])],
            # what the function ANSWERS, so a caller needing a different pointer
            # type reads the conversion off the catalog instead of assuming one
            "returns": slot_type(entry.get("returnType")),
        }
        for slot in (entry.get("params") or []) + [entry.get("returnType") or {}]:
            own = slot.get("typedef")
            if not own:
                continue
            width = slot_type({"canonical": slot["canonical"]}).rstrip("*")
            if _OWN_TYPES.setdefault(own, width) != width:
                raise SystemExit(f"catalog states {own} as both {_OWN_TYPES[own]} and {width}")
    _TEMPORAL_TYPES.update(data.get("temporalTypes") or {})
    _TYPE_ENCODINGS.update(data.get("typeEncodings") or {})
    for sql, entry in sorted((data.get("sqlTypes") or {}).items()):
        element = entry.get("element") or {}
        if element.get("byValue"):
            _SQL_SCALAR_OF.setdefault(element["cType"], sql)
    _DERIVED_INPUTS.update(derived_inputs())


def catalog_header(fn):
    """The umbrella header DECLARING `fn`, as the catalog states it.

    A classifier needs to know which header the emitted operator must include to
    reach its MEOS symbol. Spelling that as a token-to-header map inside each
    classifier is the drift class this generator exists to remove: the map has
    to be edited for every family MEOS adds, and it is wrong the moment a symbol
    moves. Both maps this replaced sent every `trgeometry` symbol to
    `meos_pose.h` while all 132 of them are declared in `meos_rgeo.h`, which
    emits an include that does not declare what the operator calls.

    Returns [] for `meos.h`, which the emitted preamble already includes, and
    for anything that is not an umbrella header — a symbol reachable only
    through an internal header cannot be called by generated code at all.
    """
    header = (_CATALOG.get(fn) or {}).get("file") or ""
    if not header or header == "meos.h" or not _UMBRELLA.fullmatch(header):
        return []
    return [header]


def pascal(meos_call):
    """Convert snake_case MEOS name to PascalCase (used for type suffixes)."""
    return "".join(p.capitalize() for p in meos_call.split("_"))


def _pascal_sqlfn(s: str) -> str:
    """Capitalise only the first character of a camelCase sqlfn token.

    "eEq" -> "EEq", "aGe" -> "AGe", "tEq" -> "TEq".
    The internal camel casing is the SQL-name convention and must not be
    flattened by the full pascal() transform.
    """
    return s[0].upper() + s[1:] if s else s


def _camel_to_upper_snake(s: str) -> str:
    """Convert camelCase sqlfn to UPPER_SNAKE for a grammar token prefix.

    "eEq" -> "E_EQ", "aGe" -> "A_GE", "tNe" -> "T_NE".
    """
    return re.sub(r"([A-Z])", r"_\1", s).upper()


# --- SHAPE classifiers ------------------------------------------------------
# Each returns a descriptor dict for `fn` if it matches, else None.

def cmp_scalar_tempfirst(fn, ret, args):
    """ever/always comparison: int fn(const Temporal*, double|int), temp first.
    Reuses build_tnumber_point_with_scalar (already in codegen_nebula.py).

    When _CATALOG carries a sqlfn for *fn* the descriptor uses the sqlfn-backed
    canonical name as primary and preserves fn.upper() as alias_sql_token.
    """
    parts = fn.split("_")
    if len(parts) < 2 or parts[0] not in ("ever", "always") or parts[1] not in ("eq", "ne", "lt", "le", "gt", "ge"):
        return None
    if return_kind(ret) != "int" or len(args) != 2 or args[0] != "Temporal*":
        return None
    if not scalar_cpp(args[1]):
        return None
    # as in the scalar-first twin, the NAME states the operand's temporal type
    base = _infer_input(fn)
    resolved = base_input(base) if base else None
    if not resolved:
        return None
    inst_make, base_ctype = resolved
    vcpp = scalar_cpp(base_ctype)
    if not vcpp:
        return None
    # type suffix = everything after the two-word verb+comparator prefix
    type_suffix = "_".join(parts[2:])
    # a record now exists for every catalogued function, so the guard tests the
    # sqlfn FIELD; a function with no SQL name keeps the fallback naming
    cat = _CATALOG.get(fn) or {}
    if cat.get("sqlfn"):
        sqlfn = cat["sqlfn"]
        nebula_name = _pascal_sqlfn(sqlfn) + pascal(type_suffix)
        sql_token = _camel_to_upper_snake(sqlfn) + "_" + type_suffix.upper()
        alias_sql_token = fn.upper()
    else:
        nebula_name = pascal(fn)
        sql_token = fn.upper()
        alias_sql_token = None
    d = {
        "nebula_name": nebula_name,
        "sql_token": sql_token,
        "meos_call": fn,
        "args": [
            {"name": "value", "nautilus_type": vcpp, "cpp_type": vcpp},
            {"name": "timestamp", "nautilus_type": "uint64_t", "cpp_type": "uint64_t"},
            {"name": "scalar", "nautilus_type": vcpp, "cpp_type": vcpp},
        ],
        "return_type": "int",
        "nautilus_return": "INT32",
        "build_tnumber_point_with_scalar": True,
        "tnumber_value_cpp_type": vcpp,
        "scalar_cpp_type": vcpp,
        "tnumber_inst_make": inst_make,
        "comment_one_liner": (
            f"Per-event {parts[0]} comparison of a single-instant {base} "
            f"(built from value+timestamp) against a scalar constant."),
    }
    if cat.get("sqlfn"):
        d["sqlfn"] = cat["sqlfn"]
        d["sqlop"] = cat["sqlop"]
    if alias_sql_token:
        d["alias_sql_token"] = alias_sql_token
    return d


def cmp_scalar_scalarfirst(fn, ret, args):
    """ever/always comparison: int fn(double|int, const Temporal*), scalar first.
    Reuses build_tnumber_scalar_first (MEOS call passes scalar as 1st arg).

    When _CATALOG carries a sqlfn for *fn* the descriptor uses the sqlfn-backed
    canonical name as primary and preserves fn.upper() as alias_sql_token.
    """
    parts = fn.split("_")
    if len(parts) < 2 or parts[0] not in ("ever", "always") or parts[1] not in ("eq", "ne", "lt", "le", "gt", "ge"):
        return None
    if return_kind(ret) != "int" or len(args) != 2 or args[1] != "Temporal*":
        return None
    if not scalar_cpp(args[0]):
        return None
    # Which temporal type the operand is, is stated by the NAME, not by the
    # scalar's C type: `always_eq_bigint_tbigint` names tbigint, and two
    # temporal types can share one C spelling anyway.
    base = _infer_input(fn)
    resolved = base_input(base) if base else None
    if not resolved:
        return None
    inst_make, base_ctype = resolved
    vcpp = scalar_cpp(base_ctype)
    if not vcpp:
        return None
    type_suffix = "_".join(parts[2:])
    # a record now exists for every catalogued function, so the guard tests the
    # sqlfn FIELD; a function with no SQL name keeps the fallback naming
    cat = _CATALOG.get(fn) or {}
    if cat.get("sqlfn"):
        sqlfn = cat["sqlfn"]
        nebula_name = _pascal_sqlfn(sqlfn) + pascal(type_suffix)
        sql_token = _camel_to_upper_snake(sqlfn) + "_" + type_suffix.upper()
        alias_sql_token = fn.upper()
    else:
        nebula_name = pascal(fn)
        sql_token = fn.upper()
        alias_sql_token = None
    d = {
        "nebula_name": nebula_name,
        "sql_token": sql_token,
        "meos_call": fn,
        "args": [
            {"name": "value", "nautilus_type": vcpp, "cpp_type": vcpp},
            {"name": "timestamp", "nautilus_type": "uint64_t", "cpp_type": "uint64_t"},
            {"name": "scalar", "nautilus_type": vcpp, "cpp_type": vcpp},
        ],
        "return_type": "int",
        "nautilus_return": "INT32",
        "build_tnumber_scalar_first": True,
        "tnumber_value_cpp_type": vcpp,
        "scalar_cpp_type": vcpp,
        "tnumber_inst_make": inst_make,
        "comment_one_liner": (
            f"Per-event {parts[0]} comparison of a scalar constant against a "
            f"single-instant {base} (built from value+timestamp); scalar-first MEOS arg order."),
    }
    if cat.get("sqlfn"):
        d["sqlfn"] = cat["sqlfn"]
        d["sqlop"] = cat["sqlop"]
    if alias_sql_token:
        d["alias_sql_token"] = alias_sql_token
    return d


def cmp_two_temporal(fn, ret, args):
    """Generic two-temporal comparison: int fn(const Temporal*, const Temporal*)
    on the *_temporal_temporal functions. Builds two single-instant tfloats from
    (valueA,tsA)/(valueB,tsB) and reuses build_two_tnumber_points.

    When _CATALOG carries a sqlfn for *fn* the descriptor uses the sqlfn-backed
    canonical name as primary and preserves fn.upper() as alias_sql_token.
    """
    if return_kind(ret) != "int" or args != ("Temporal*", "Temporal*") or not fn.endswith("_temporal_temporal"):
        return None
    resolved = base_input("tfloat")
    if not resolved:
        return None
    inst_make, vcpp = resolved
    # type suffix is always "temporal_temporal" for this shape
    type_suffix = "temporal_temporal"
    # a record now exists for every catalogued function, so the guard tests the
    # sqlfn FIELD; a function with no SQL name keeps the fallback naming
    cat = _CATALOG.get(fn) or {}
    if cat.get("sqlfn"):
        sqlfn = cat["sqlfn"]
        nebula_name = _pascal_sqlfn(sqlfn) + pascal(type_suffix)
        sql_token = _camel_to_upper_snake(sqlfn) + "_" + type_suffix.upper()
        alias_sql_token = fn.upper()
    else:
        nebula_name = pascal(fn)
        sql_token = fn.upper()
        alias_sql_token = None
    d = {
        "nebula_name": nebula_name,
        "sql_token": sql_token,
        "meos_call": fn,
        "args": [
            {"name": "valueA", "nautilus_type": vcpp, "cpp_type": vcpp},
            {"name": "tsA", "nautilus_type": "uint64_t", "cpp_type": "uint64_t"},
            {"name": "valueB", "nautilus_type": vcpp, "cpp_type": vcpp},
            {"name": "tsB", "nautilus_type": "uint64_t", "cpp_type": "uint64_t"},
        ],
        "return_type": "int",
        "nautilus_return": "INT32",
        "build_two_tnumber_points": True,
        "tnumber_value_cpp_type": vcpp,
        "tnumber_inst_make": inst_make,
        "comment_one_liner": (
            f"Per-event {fn.split('_')[0]} comparison between two single-instant "
            f"temporals (built from valueA/tsA and valueB/tsB)."),
    }
    if cat.get("sqlfn"):
        d["sqlfn"] = cat["sqlfn"]
        d["sqlop"] = cat["sqlop"]
    if alias_sql_token:
        d["alias_sql_token"] = alias_sql_token
    return d


def _args(spec):
    return [{"name": n, "nautilus_type": t,
             "cpp_type": "const char*" if t == "VariableSizedData" else t} for n, t in spec]


# per-template SQL arg layouts (must match the physical-cpp template's parameterValues order)
_A_TGEO_GEO = [("lon", "double"), ("lat", "double"), ("timestamp", "uint64_t"), ("geometry", "VariableSizedData")]
_A_TWO_TGEO = [("lonA", "double"), ("latA", "double"), ("tsA", "uint64_t"),
               ("lonB", "double"), ("latB", "double"), ("tsB", "uint64_t")]
_A_TCB_CB   = [("lon", "double"), ("lat", "double"), ("radius", "double"), ("timestamp", "uint64_t"), ("cbuffer", "VariableSizedData")]
_A_TWO_TCB  = [("lonA", "double"), ("latA", "double"), ("radiusA", "double"), ("tsA", "uint64_t"),
               ("lonB", "double"), ("latB", "double"), ("radiusB", "double"), ("tsB", "uint64_t")]


# result kind (return_kind) -> the C++ type and the Nautilus type it is answered as
_SCALAR_RET = {"int": ("int", "INT32"), "double": ("double", "FLOAT64"), "bool": ("bool", "BOOLEAN")}


def _mk_scalar(fn, flag, argspec, note, rk="int"):
    rt, nr = _SCALAR_RET[rk]
    return {
        "nebula_name": pascal(fn),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "args": _args(argspec),
        "return_type": rt,
        "nautilus_return": nr,
        flag: True,
        "comment_one_liner": note,
    }


def sprel_scalar_existing(fn, ret, args):
    """Scalar-returning (int/double/bool) spatial-relation / comparison / topological /
    distance whose per-event input build is already covered by an existing
    physical-cpp template. Routes by arg-shape + type token; returns None for
    shapes needing a new template (tnpoint/tpose native two-temporal, reversed-arg,
    text/bool object args, non-scalar return)."""
    rk = return_kind(ret)
    if rk not in _SCALAR_RET:
        return None
    if args == ("Temporal*", "GSERIALIZED*") and ("_tgeo_" in fn or "_tpoint_" in fn or "_tspatial_" in fn):
        return _mk_scalar(fn, "build_temporal_point", _A_TGEO_GEO,
                          f"Per-event {fn}: single-instant tgeompoint vs a static geometry -> {rk}.", rk)
    if args == ("Temporal*", "Temporal*") and "tcbuffer" in fn:
        return _mk_scalar(fn, "build_two_tcbuffer_points", _A_TWO_TCB,
                          f"Per-event {fn} between two single-instant tcbuffers -> {rk}.", rk)
    if args == ("Temporal*", "Temporal*") and not ("tnpoint" in fn or "tpose" in fn or "tnumber" in fn):
        return _mk_scalar(fn, "build_two_temporal_points", _A_TWO_TGEO,
                          f"Per-event {fn} between two single-instant tgeompoints -> {rk}.", rk)
    if args == ("Temporal*", "Cbuffer*"):
        return _mk_scalar(fn, "build_tcbuffer_point_cbuffer", _A_TCB_CB,
                          f"Per-event {fn}: single-instant tcbuffer vs a static cbuffer -> {rk}.", rk)
    return None


# leading/embedded type token -> generic input-builder key (codegen_nebula GENERIC_INPUTS)
# Which input machinery a function name asks for.
#
# Two kinds of token appear in a MEOS name. A CONCRETE temporal type names
# itself, and the catalog lists every one of them. A CLASS token — tnumber,
# tgeo, tpoint, tspatial — names a set rather than a type, and the catalog
# states the membership as per-type flags, so the class resolves to a member
# the emitter can actually build rather than to a name written down here.
#
# The buildable set is codegen_nebula's, not the catalog's: a type is only
# usable as an operand if that module carries a builder for it. Asking it
# directly keeps the two from drifting, which a table restating its keys cannot.
# ⛔ NOT DERIVABLE FROM THE CATALOG, and a measurement says so rather than a
# preference. A CLASS token — tnumber, tgeo, tpoint, tspatial — names a SET, and
# an operand has to be built as one concrete member of it. The catalog states
# the membership (the `number` and `spatial` flags of temporalTypes) but not
# WHICH member represents the class, because that is not a fact about MEOS: it
# is this emitter choosing what a `tspatial` operand shall be built as.
#
# The choice is not derivable, and the alternatives are not equivalent: picking
# the first buildable member alphabetically resolves `tspatial` to `tcbuffer`,
# so `above_stbox_tspatial` and 57 siblings parse a circular buffer where a
# geometry point is meant, and a generic shape then matches
# `acovers_trgeometry_geo` ahead of the dedicated trgeometry classifier. The
# values below ARE the choice; the catalog states the membership, not the
# representative.
_GENERIC_INPUT_FOR = [
    ("tgeompoint", "tgeompoint"), ("tgeogpoint", "tgeompoint"), ("tgeometry", "tgeometry"),
    ("tcbuffer", "tcbuffer"), ("tnpoint", "tnpoint"), ("tpose", "tpose"),
    ("tfloat", "tfloat"), ("tint", "tint"), ("tbool", "tbool"),
    ("tnumber", "tfloat"), ("tgeo", "tgeompoint"), ("tpoint", "tgeompoint"),
    ("tspatial", "tgeompoint"),
]



def scalar_base_input(temporal_type):
    """The event fields and MEOS constructor for a temporal type built from ONE
    by-value scalar, or None if the catalog does not describe one.

    `<T>inst_make(base, TimestampTz)` is the constructor MEOS names for every
    temporal type, and the catalog carries its parameter types, what it returns
    and the header declaring it. Where the base parameter is a plain by-value C
    type, the operand needs no text grammar at all: the event's single value
    goes straight into the constructor. That is what retires the per-type WKT
    table, whose eight hand-written entries were the generator's last statement
    of a fact the catalog already makes.

    A base that is a type of its own -- `H3Index`, `Quadbin`, `S2CellId` -- is
    carried as the width the catalog states for it. Three cases decline rather
    than guess. A POINTER base -- a Cbuffer, a Pose, an Npoint, a geometry --
    needs that value built first, which is a separate question. A base whose
    width this binding has no stream spelling for has no field to carry it. And
    a constructor whose second slot is not `TimestampTz` does not take the
    `TimestampTz` the emitted builder passes it.
    """
    name = f"{temporal_type}inst_make"
    fn = _CATALOG.get(name)
    if not fn:
        return None
    params = fn.get("params") or []
    if len(params) != 2 or "*" in params[0] or params[1] != "TimestampTz":
        return None
    cpp = scalar_cpp(params[0])
    if not cpp:
        return None
    spec = {
        "fields": [["value", cpp], ["ts", "uint64_t"]],
        "ctor": name,
        "headers": catalog_header(name),
    }
    # the constructors answer a TInstant *, which the operand slot holds as the
    # Temporal * it is the first member of; the catalog states which it is
    if fn.get("returns") != "Temporal*":
        spec["cast"] = "Temporal *"
    return spec


# temporal type -> its derived operand builder, filled by load_catalog(). A
# concrete type that HAS one needs no row in the class table below: the token
# names the type, and the type names its own constructor.
_DERIVED_INPUTS: dict = {}


def derived_inputs():
    """Every temporal type this generator can build an operand for, derived."""
    return {t: spec for t in sorted(_TEMPORAL_TYPES)
            if (spec := scalar_base_input(t))}



# C type name -> its catalog encoding entry, filled by load_catalog(). The
# encodings state the parser and serializer MEOS gives each type.
_TYPE_ENCODINGS: dict = {}


def text_value_input(ctype):
    """The operand builder for a static value carried as a text field, or None.

    A value of a static type -- a box, a circular buffer, a pose, a network point
    -- travels as the text its own `_out` writes and is read back with its `_in`.
    The catalog states both in `typeEncodings`, together with the header
    declaring the parser, so a shape needs to name neither.

    The parser is only unambiguous when it is named for the type itself: the
    encoding for `Span` is `bigintspan_in`, one variety of many, and a `Span *`
    argument does not say which. Such a type declines rather than parse an
    integer span where a timestamp span is meant.
    """
    bare = ctype.rstrip("*")
    enc = _TYPE_ENCODINGS.get(bare) or {}
    parser = enc.get("in")
    if not parser or parser != bare.lower() + "_in":
        return None
    return {
        "fields": [["box", "VariableSizedData"]],
        "parser": parser,
        "cpp_type": bare,
        "headers": catalog_header(parser),
    }


def _operand_phrase(inp):
    """How to name an operand of this input type in a generated comment.

    Every per-type builder assembles ONE instant from the event's fields, but
    the hex-WKB builder parses whatever temporal the field carries, which is a
    whole value and not an instant.
    """
    return ("a hex-WKB temporal" if inp == "wkb_temporal"
            else f"single-instant {inp}")


def _infer_input(fn):
    """The input machinery the operand of `fn` needs.

    A MEOS name states its SUBJECT first, so the operand is the type token
    appearing EARLIEST in the name. Taking the first entry of the table instead
    reads `tcbuffer_to_tgeompoint` as a tgeompoint operand, which is its RESULT:
    a conversion names what it produces after what it consumes, and 13 of the
    19 conversions invert under table order.
    """
    # When the leading token names a temporal type, that type IS the operand,
    # and a later token in the name is the RESULT — `tbigint_to_tfloat` consumes
    # a tbigint. If nothing can build that type the shape declines rather than
    # falling through to the result, which would marshal the wrong operand.
    # a concrete type with a derived builder is its own operand; the class
    # table states only which member a CLASS token stands for
    candidates = [(t, t) for t in _DERIVED_INPUTS] + _GENERIC_INPUT_FOR
    head = fn.split("_", 1)[0]
    if head in _TEMPORAL_TYPES:
        return dict(candidates).get(head)
    best = None
    for tok, inp in candidates:
        at = None
        if fn.startswith(tok + "_"):
            at = 0
        elif ("_" + tok + "_") in fn:
            at = fn.find("_" + tok + "_") + 1
        elif fn.endswith("_" + tok):
            at = len(fn) - len(tok)
        if at is not None and (best is None or at < best[0]):
            best = (at, inp)
    if best:
        return best[1]
    # A name whose operand token is the bare `temporal` states no concrete type,
    # so no per-type builder applies and the operand arrives already serialized:
    # the hex-WKB builder parses whichever temporal it carries.
    if "temporal" in fn.split("_"):
        return "wkb_temporal"
    return None


def temporal_unary_scalar(fn, ret, args):
    """Unary scalar accessor: int|double|bool fn(const Temporal*). Generic shape;
    input type inferred from the name token."""
    if args != ("Temporal*",):
        return None
    rk = return_kind(ret)
    if not rk:
        return None
    inp = _infer_input(fn)
    if not inp:
        return None
    return {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp, "extra_args": [], "return_kind": rk,
        "comment_one_liner": f"Per-event {fn}: {rk} accessor over {_operand_phrase(inp)}.",
    }





def temporal_x_scalar(fn, ret, args):
    """int|double|bool fn(const Temporal*, scalar). Generic shape, one scalar extra."""
    if len(args) != 2 or args[0] != "Temporal*" or not scalar_cpp(args[1]):
        return None
    rk = return_kind(ret)
    inp = _infer_input(fn)
    if not rk or not inp:
        return None
    return {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp,
        "extra_args": [{"kind": "scalar", "cpp": scalar_cpp(args[1])}], "return_kind": rk,
        "comment_one_liner": f"Per-event {fn}: {_operand_phrase(inp)} against a scalar -> {rk}.",
    }


def temporal_x_geom(fn, ret, args):
    """int|double|bool fn(const Temporal*, const GSERIALIZED*). Generic shape, one geom extra."""
    geom_first = args == ("GSERIALIZED*", "Temporal*")
    if not geom_first and args != ("Temporal*", "GSERIALIZED*"):
        return None
    rk = return_kind(ret)
    inp = _infer_input(fn)
    if not rk or not inp:
        return None
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp,
        "extra_args": [{"kind": "geom"}], "return_kind": rk,
        "comment_one_liner": f"Per-event {fn}: {_operand_phrase(inp)} against a static geometry -> {rk}.",
    }
    if geom_first:
        d["literal_first"] = True
    return d


def temporal_unary_transform(fn, ret, args):
    """Temporal* fn(const Temporal*) — a per-event transform of one operand.

    The operand arrives as its event fields and the result leaves as hex-WKB in
    the arena, the exchange form two_temporal_temporal already uses, so one
    operator's output can feed the next.
    """
    if args != ("Temporal*",) or ret != "Temporal*":
        return None
    inp = _infer_input(fn)
    if not inp:
        return None
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp, "extra_args": [],
        "return_kind": "wkb",
        "comment_one_liner": f"Per-event {fn}: {_operand_phrase(inp)} -> hex-WKB temporal.",
    }
    hdr = catalog_header(fn)
    if hdr:
        d["extra_headers"] = hdr
    return d


def temporal_geom_transform(fn, ret, args):
    """Temporal* fn(const Temporal*, const GSERIALIZED*) — a transform against a
    static geometry literal, the result serialized to hex-WKB."""
    geom_first = args == ("GSERIALIZED*", "Temporal*")
    if ret != "Temporal*" or (not geom_first and args != ("Temporal*", "GSERIALIZED*")):
        return None
    inp = _infer_input(fn)
    if not inp:
        return None
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp,
        "extra_args": [{"kind": "geom"}], "return_kind": "wkb",
        "comment_one_liner": (
            f"Per-event {fn}: {_operand_phrase(inp)} against a static geometry "
            "-> hex-WKB temporal."),
    }
    if geom_first:
        d["literal_first"] = True
    hdr = catalog_header(fn)
    if hdr:
        d["extra_headers"] = hdr
    return d


def temporal_scalar_transform(fn, ret, args):
    """Temporal* fn(const Temporal*, scalar) — a transform against a scalar
    literal, the result serialized to hex-WKB."""
    if len(args) != 2 or args[0] != "Temporal*" or not scalar_cpp(args[1]):
        return None
    if ret != "Temporal*":
        return None
    inp = _infer_input(fn)
    if not inp:
        return None
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp,
        "extra_args": [{"kind": "scalar", "cpp": scalar_cpp(args[1])}],
        "return_kind": "wkb",
        "comment_one_liner": (
            f"Per-event {fn}: {_operand_phrase(inp)} against a {args[1]} literal "
            "-> hex-WKB temporal."),
    }
    hdr = catalog_header(fn)
    if hdr:
        d["extra_headers"] = hdr
    return d


def _result_temporal_type(fn):
    """The temporal type a transform's result carries.

    A conversion names its result after `_to_`, and any other transform answers
    in its subject's own type: `tfloat_ceil` answers a tfloat. Both readings are
    checked against the catalog's temporal types, so a name that merely looks
    like one resolves to nothing.
    """
    cand = fn.split("_to_")[-1] if "_to_" in fn else fn.split("_", 1)[0]
    return cand if cand in _TEMPORAL_TYPES else None


# Result kind of the extracted value (return_kind of its C type) -> the
# marshaller that carries it. The names on the right belong to this emitter, so
# they are stated here; which MEOS type each corresponds to is read from the
# catalog.
_EXTRACT_KIND = {"int": "extract_int", "double": "extract_double", "bool": "extract_bool"}


def _result_extract(fn):
    """(return_kind, accessor) for a transform whose instant carries a scalar.

    The result's temporal type decides both: its base C type selects the
    marshaller, and MEOS reads the value of such an instant through
    `<type>_start_value`. None where the catalog describes neither, so the shape
    declines rather than naming an accessor that may not exist.
    """
    result = _result_temporal_type(fn)
    resolved = base_input(result) if result else None
    if not resolved:
        return None
    kind = _EXTRACT_KIND.get(return_kind(resolved[1]))
    accessor = f"{result}_start_value"
    if not kind or accessor not in _CATALOG:
        return None
    return kind, accessor


def temporal_extract_scalar(fn, ret, args):
    """Unary Temporal->Temporal* transform whose single-instant result carries a
    scalar value (tfloat_ceil, tbool_to_tint, ...). Generic shape with an extract
    marshaler. Result/text/geo-returning transforms are deferred (varsize)."""
    if ret != "Temporal*" or args != ("Temporal*",):
        return None
    inp = _infer_input(fn)
    extract = _result_extract(fn)
    if not inp or not extract:
        return None
    rk, accessor = extract
    return {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp, "extra_args": [], "return_kind": rk,
        # the descriptor names the accessor, so the emitter needs no table of
        # which MEOS function reads the value of which temporal type
        "extract_fn": accessor,
        "comment_one_liner": f"Per-event {fn}: {_operand_phrase(inp)} transform, value extracted -> {rk[8:]}.",
    }


# A box literal operand is resolved from the catalog, not from a table.
#
# Parsing one at runtime needs three facts: the C++ type to declare, the MEOS
# function that parses its text form, and the header declaring that function.
# All three are catalogued. The C++ type is the argument's own C type without
# its pointer; the parser is `<token>_in`, the naming rule MEOS follows for
# every text input; and the header is where the catalog says that parser is
# declared. A table spelling the same three facts has to be extended for every
# box type MEOS adds, and says nothing when one is missing.


def _box_operand(token, ctype):
    """(cpp type, parser, header) for a box literal, or None when uncatalogued.

    `token` is the type name the function name states, `ctype` its C argument
    type. Returning None when the catalog carries no `<token>_in` is what keeps
    this honest: the shape declines rather than emitting a call to a parser that
    does not exist.
    """
    parser = f"{token}_in"
    if parser not in _CATALOG:
        return None
    header = catalog_header(parser)
    return ctype.replace("*", "").strip(), parser, (header[0] if header else "meos.h")


def _box_token_from_name(fn):
    """The type token the function name ends with, when the catalog parses it."""
    tail = fn.rsplit("_", 1)[-1]
    return tail if f"{tail}_in" in _CATALOG else None


def temporal_x_box(fn, ret, args):
    """int|double|bool fn over a Temporal and an STBox/TBox/Span query LITERAL,
    in EITHER argument order (e.g. `left_tspatial_stbox(temp, box)` and
    `above_stbox_tspatial(box, temp)`). The literal is parsed at runtime
    (stbox_in/tbox_in/tstzspan_in). For the temporal-first form the box type is
    the name suffix (distinguishing tstzspan from numspan); for the box-first
    form it is the C arg type (STBox/TBox)."""
    if len(args) != 2:
        return None
    rk = return_kind(ret)
    inp = _infer_input(fn)
    if not rk or not inp:
        return None
    literal_first = False
    if args[0] == "Temporal*" and args[1] in ("STBox*", "TBox*", "Span*"):
        tok = _box_token_from_name(fn)
        operand = _box_operand(tok, args[1]) if tok else None
        if not operand:
            return None
        bt, parser, hdr = operand
    elif args[1] == "Temporal*" and args[0] in ("STBox*", "TBox*"):
        # Box-first: the name ends with the TEMPORAL operand, so the box type
        # comes from its C argument type. A bare `Span*` is excluded here on
        # purpose — it names no single type (tstzspan, floatspan, numspan all
        # wear it), so only the temporal-first form, where the name states the
        # token, can resolve one.
        tok = args[0].replace("*", "").strip().lower()
        operand = _box_operand(tok, args[0])
        if not operand:
            return None
        bt, parser, hdr = operand
        literal_first = True
    else:
        return None
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": inp, "return_kind": rk,
        "extra_args": [{"kind": "box", "box_type": bt, "parser": parser, "header": hdr}],
        "comment_one_liner": f"Per-event {fn}: {_operand_phrase(inp)} against a {bt} literal -> {rk}.",
    }
    if literal_first:
        d["literal_first"] = True
    return d


def two_static_values(fn, ret, args):
    """bool|int|double fn(const T*, const T*) over two STATIC values of one type,
    each carried as the text its own `_out` writes -- a box, a circular buffer, a
    pose, a network point. The first is the primary operand and the second a
    `box`-kind extra arg; both are parsed by the type's `_in` and freed.

    This is the cross-vehicle comparison of two per-vehicle aggregates (GROUP BY
    vehicle_id, compared pairwise downstream) for a box, and the plain comparison
    of two literals for the rest.

    Which type this is, and how it is parsed, comes from the catalog rather than
    from a name written here, so every type MEOS gives a matching `_in` is
    answered by this one shape."""
    if len(args) != 2 or args[0] != args[1] or not args[0].endswith("*"):
        return None
    rk = return_kind(ret)
    if not rk:
        return None
    spec = text_value_input(args[0])
    if not spec:
        return None
    bt = spec["cpp_type"]
    hdr = (spec["headers"] or ["meos.h"])[0]
    return {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": bt.lower() + "_text", "return_kind": rk,
        "input_spec": spec,
        "extra_args": [{"kind": "box", "box_type": bt,
                        "parser": spec["parser"], "header": hdr}],
        "comment_one_liner": f"Per-event {fn}: two per-vehicle extent {bt}es -> {rk}.",
    }


def two_temporal_scalar(fn, ret, args):
    """bool|int|double fn(const Temporal*, const Temporal*) over TWO temporal
    operands carried as hex-WKB VARSIZED fields — the cross-vehicle f(trajA, trajB)
    scalar shape (e.g. two per-vehicle aggregate outputs compared in a self-join).
    The first temporal is the primary wkb_temporal input; the second is a
    wkb_temporal extra arg; both temporal_from_hexwkb-parsed and freed."""
    if len(args) != 2 or args[0] != "Temporal*" or args[1] != "Temporal*":
        return None
    rk = return_kind(ret)
    if not rk:
        return None
    # the meos_call's type may live outside meos.h/meos_geo.h; the catalog says where
    extra_headers = catalog_header(fn)
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": "wkb_temporal", "return_kind": rk,
        "extra_args": [{"kind": "wkb_temporal"}],
        "comment_one_liner": f"Per-event {fn}: two hex-WKB temporal operands -> {rk}.",
    }
    if extra_headers:
        d["extra_headers"] = extra_headers
    return d


def two_temporal_temporal(fn, ret, args):
    """Temporal* fn(const Temporal*, const Temporal*) over TWO temporal operands
    carried as hex-WKB VARSIZED fields, returning a Temporal* serialized back to
    hex-WKB VARSIZED — the cross-vehicle f(trajA, trajB) -> trajectory shape
    (temporal distance / arithmetic / topology between two per-vehicle aggregate
    outputs in a self-join). Both operands temporal_from_hexwkb-parsed and freed;
    the result temporal_as_hexwkb-serialized into the arena and the MEOS result
    freed. The output VARSIZED can itself feed another per-event MEOS operator."""
    if len(args) != 2 or args[0] != "Temporal*" or args[1] != "Temporal*":
        return None
    if ret != "Temporal*":
        return None
    # the meos_call symbol may live outside meos.h/meos_geo.h; the catalog says where
    extra_headers = catalog_header(fn)
    d = {
        "nebula_name": pascal(fn), "sql_token": fn.upper(), "meos_call": fn,
        "build_generic": True, "input_type": "wkb_temporal", "return_kind": "wkb",
        "extra_args": [{"kind": "wkb_temporal"}],
        "comment_one_liner": f"Per-event {fn}: two hex-WKB temporal operands -> hex-WKB temporal.",
    }
    if extra_headers:
        d["extra_headers"] = extra_headers
    return d


# --- Trgeometry spatial predicate shapes (W148/W149 wave) -------------------
# slot_type() reads `const GSERIALIZED *` as "GSERIALIZED*" (qualifiers dropped,
# pointer depth kept). Classifiers use GSERIALIZED* for every geometry argument.
#
# Five classifiers, each selecting the correct emit_trgeometry_operator build key:
#
#   trgeometry_geo_predicate      (Temporal*, GSERIALIZED*)  int  — e/a intersects/disjoint/covers/touches
#   geo_trgeometry_predicate      (GSERIALIZED*, Temporal*)  int  — geo-first: econtains/acontains/ecovers/acovers
#   trgeometry_geo_dwithin        (Temporal*, GSERIALIZED*, double) int — edwithin/adwithin with distance
#   trgeometry_trgeometry_predicate (Temporal*, Temporal*) int — both-trgeometry predicates
#   trgeometry_trgeometry_dwithin  (Temporal*, Temporal*, double) int — both-trgeometry dwithin
#
# Each covers the "compact" (trgeometryinst_make) subtree; the "nad" subtypes
# (ever_eq/always_eq/nad_) are caught by the same arg-shape but different name
# prefixes. The classifier checks name tokens to pick the right build key.

_TRGEO_NAME_IS_EQ_NE = frozenset(["ever_eq", "ever_ne", "always_eq", "always_ne"])


def _is_eq_ne(fn):
    return any(fn.startswith(p + "_") for p in _TRGEO_NAME_IS_EQ_NE)


def _trgeo_brief(fn):
    """Derive the short brief string matching the probe's comment_one_liner."""
    verb = fn.split("_")[0]          # eintersects / adisjoint / ever / always / nad
    if verb == "nad":
        if fn.endswith("_geo"):
            return ("Returns the nearest approach distance between a 2D trgeometry "
                    "instant and a static geometry.")
        return "Returns the nearest approach distance between two 2D trgeometry instants."
    if verb in ("ever", "always"):
        # ever_eq / ever_ne / always_eq / always_ne
        op2 = fn.split("_")[1]   # eq or ne
        adj = "equal" if op2 == "eq" else "not equal"
        quant = "always" if verb == "always" else "ever"
        if "_trgeometry_geo" in fn:
            return (f"Returns 1.0 if the 2D trgeometry instant is {quant} {adj} "
                    f"to the static geometry.")
        if "_geo_trgeometry" in fn:
            return (f"Returns 1.0 if the static geometry is {quant} {adj} "
                    f"to the 2D trgeometry instant.")
        return f"Returns 1.0 if the two 2D trgeometry instants are {quant} {adj}."
    # dwithin variants have a dist arg — use a specific phrasing
    if verb in ("edwithin", "adwithin"):
        if "_trgeometry_geo" in fn:
            return (f"Returns 1 if the trgeometry instant is within dist of the geometry "
                    f"({verb}).")
        return f"Returns 1 if the two trgeometry instants are within dist ({verb})."
    # remaining spatial predicates: eintersects / adisjoint / ecovers / …
    if "_geo_trgeometry" in fn:
        return f"Returns 1 if the geometry {verb} the trgeometry instant."
    if "_trgeometry_geo" in fn:
        return f"Returns 1 if the trgeometry instant {verb} the geometry."
    return f"Returns 1 if the two trgeometry instants {verb}."


def trgeometry_geo_predicate(fn, ret, args):
    """int fn(Temporal*, GSERIALIZED*) — trgeometry_geo spatial predicates and eq/ne.

    Routes to build_trgeometry_geo (compact, trgeometryinst_make) for the
    spatial-predicate families (eintersects/adisjoint/ecovers/etouches/…) and
    to build_trgeometry_geo_nad (nad, trgeoinst_make) for ever_eq/always_eq/…"""
    if return_kind(ret) != "int" or args != ("Temporal*", "GSERIALIZED*"):
        return None
    # Must be a trgeometry function (not a plain tgeo/tpoint that hits "GSERIALIZED*" too)
    if "trgeometry" not in fn:
        return None
    build_key = "build_trgeometry_geo_nad" if _is_eq_ne(fn) else "build_trgeometry_geo"
    d = {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "int",
        "nautilus_return": "INT32",
        build_key: True,
        "comment_one_liner": _trgeo_brief(fn),
    }
    return d


def geo_trgeometry_predicate(fn, ret, args):
    """int fn(GSERIALIZED*, Temporal*) — geo-first trgeometry predicates and eq/ne.

    Routes to build_geo_trgeometry (compact, trgeometryinst_make) for spatial
    predicates (econtains/acontains/ecovers/acovers_geo_trgeometry) and to
    build_geo_trgeometry_eq (nad, trgeoinst_make) for ever_eq/always_eq geo-first."""
    if return_kind(ret) != "int" or args != ("GSERIALIZED*", "Temporal*"):
        return None
    if "trgeometry" not in fn:
        return None
    build_key = "build_geo_trgeometry_eq" if _is_eq_ne(fn) else "build_geo_trgeometry"
    d = {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "int",
        "nautilus_return": "INT32",
        build_key: True,
        "comment_one_liner": _trgeo_brief(fn),
    }
    return d


def trgeometry_geo_dwithin(fn, ret, args):
    """int fn(Temporal*, GSERIALIZED*, double) — trgeometry_geo dwithin with distance arg."""
    if return_kind(ret) != "int" or args != ("Temporal*", "GSERIALIZED*", "double"):
        return None
    if "trgeometry" not in fn:
        return None
    d = {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "int",
        "nautilus_return": "INT32",
        "build_trgeometry_geo_with_dist": True,
        "comment_one_liner": _trgeo_brief(fn),
    }
    return d


def trgeometry_trgeometry_predicate(fn, ret, args):
    """int fn(Temporal*, Temporal*) — trgeometry-vs-trgeometry predicates.

    Routes to build_trgeometry_trgeometry (compact) for spatial predicates and
    to build_trgeometry_trgeometry_nad (nad, trgeoinst_make) for ever_eq/always_eq.
    Also covers nad_trgeometry_trgeometry (double) via the double branch below —
    this classifier handles only int-returning variants."""
    if return_kind(ret) != "int" or args != ("Temporal*", "Temporal*"):
        return None
    if "trgeometry" not in fn:
        return None
    build_key = ("build_trgeometry_trgeometry_nad" if _is_eq_ne(fn)
                 else "build_trgeometry_trgeometry")
    d = {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "int",
        "nautilus_return": "INT32",
        build_key: True,
        "comment_one_liner": _trgeo_brief(fn),
    }
    return d


def trgeometry_trgeometry_dwithin(fn, ret, args):
    """int fn(Temporal*, Temporal*, double) — trgeometry dwithin with distance."""
    if return_kind(ret) != "int" or args != ("Temporal*", "Temporal*", "double"):
        return None
    if "trgeometry" not in fn:
        return None
    d = {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "int",
        "nautilus_return": "INT32",
        "build_trgeometry_trgeometry_with_dist": True,
        "comment_one_liner": _trgeo_brief(fn),
    }
    return d


def trgeometry_nad(fn, ret, args):
    """double fn(Temporal*, GSERIALIZED* | Temporal*) — nad nearest-approach-distance.

    Two sub-shapes: trgeometry_geo (Temporal*, GSERIALIZED*) and trgeometry_trgeometry
    (Temporal*, Temporal*). Both emit double-returning nad layouts. The two-temporal
    branch requires fn.endswith("_trgeometry") to exclude nad_trgeometry_tpoint."""
    if return_kind(ret) != "double" or "trgeometry" not in fn or not fn.startswith("nad_"):
        return None
    if args == ("Temporal*", "GSERIALIZED*"):
        build_key = "build_nad_trgeometry_geo"
    elif args == ("Temporal*", "Temporal*") and fn.endswith("_trgeometry"):
        build_key = "build_nad_trgeometry_trgeometry"
    else:
        return None
    return {
        "nebula_name": "".join(p.capitalize() for p in fn.split("_")),
        "sql_token": fn.upper(),
        "meos_call": fn,
        "return_type": "double",
        "nautilus_return": "FLOAT64",
        build_key: True,
        "comment_one_liner": _trgeo_brief(fn),
    }


SHAPES = {
    "cmp_scalar_tempfirst": cmp_scalar_tempfirst,
    "cmp_scalar_scalarfirst": cmp_scalar_scalarfirst,
    "cmp_two_temporal": cmp_two_temporal,
    "two_temporal_scalar": two_temporal_scalar,
    "two_temporal_temporal": two_temporal_temporal,
    "sprel_scalar_existing": sprel_scalar_existing,
    "temporal_unary_scalar": temporal_unary_scalar,
    "temporal_x_scalar": temporal_x_scalar,
    "temporal_x_geom": temporal_x_geom,
    "temporal_extract_scalar": temporal_extract_scalar,
    "temporal_x_box": temporal_x_box,
    "temporal_unary_transform": temporal_unary_transform,
    "temporal_geom_transform": temporal_geom_transform,
    "temporal_scalar_transform": temporal_scalar_transform,
    "two_static_values": two_static_values,
    "trgeometry_geo_predicate": trgeometry_geo_predicate,
    "geo_trgeometry_predicate": geo_trgeometry_predicate,
    "trgeometry_geo_dwithin": trgeometry_geo_dwithin,
    "trgeometry_trgeometry_predicate": trgeometry_trgeometry_predicate,
    "trgeometry_trgeometry_dwithin": trgeometry_trgeometry_dwithin,
    "trgeometry_nad": trgeometry_nad,
}


# --- the catalog IS the input ----------------------------------------------
#
# A header dump plus a hand-written gap list is two hand-maintained inputs
# standing between the generator and the single source of truth, and it is the
# anti-pattern the North Star names: a binding is a pure catalog projection,
# never a hand list. The catalog already carries every signature and every
# function's api/category/file, so both inputs are derivable and neither has to
# be curated. `--catalog` is the only input.

# The umbrella headers a consumer may include: meos.h and meos_<family>.h, and
# never an internal one. A symbol declared only in an internal header cannot be
# called by generated code even when the catalog calls it public.
_UMBRELLA = re.compile(r"meos(_[a-z0-9]+)?\.h$")

# Categories that carry a per-event streamable operator. io/constructor/
# lifecycle/index/aggregate describe a value's life or its text form, not a
# transformation of a stream element, and are residue by category rather than
# by shape.
_STREAMABLE_CATEGORIES = {"predicate", "transformation", "accessor", "setop"}


def catalog_sigs(path):
    """name -> (ret, (arg-type, ...)), each type as slot_type() reads it."""
    out = {}
    for f in json.load(open(path))["functions"]:
        ret = slot_type(f.get("returnType"))
        args = tuple(slot_type(p) for p in (f.get("params") or []))
        out[f["name"]] = (ret, tuple(a for a in args if a and a != "void"))
    return out


def catalog_candidates(path):
    """Every public function a consumer can actually call, with its catalog facts."""
    out = {}
    for f in json.load(open(path))["functions"]:
        if f.get("api") != "public":
            continue
        out[f["name"]] = {"file": f.get("file") or "",
                          "category": f.get("category"),
                          "family": f.get("family")}
    return out


def reachable_header(header):
    """Whether generated code can reach a symbol declared in `header`.

    An operator calls its MEOS entry by including the umbrella header the
    catalog names for it. A symbol whose only declaration is an INTERNAL header
    has no include a consumer may take, so it cannot be called at all, whatever
    its api field says -- `nad_tpointcloud_tpointcloud` is public and is
    declared in `tpc_boxops.h`, and the operator emitted for it named a symbol
    the translation unit could not see.
    """
    return bool(header) and bool(_UMBRELLA.fullmatch(header)) and "internal" not in header


def _residue_reason(fn, ret, args, facts):
    """Why this public function carries no per-event streamable operator.

    Returns a reason string, or None when the function IS a candidate and its
    absence from the generated set is a GAP the generator owes rather than a
    property of the function.
    """
    if not reachable_header(facts["file"]):
        return "RESIDUE:internal-header"
    category = facts["category"]
    if category in ("io", "constructor", "lifecycle", "index", "aggregate"):
        return f"RESIDUE:{category}"
    if category not in _STREAMABLE_CATEGORIES:
        return f"DEFERRED:category-{category}"
    # A pointer-to-pointer or a scalar out-parameter returns through its
    # argument list, which no per-event operator signature can express.
    if any(a.endswith("**") for a in args):
        return "RESIDUE:out-param-array"
    if ret in ("void", "") and any(a.endswith("*") for a in args):
        return "RESIDUE:out-param-scalar"
    if "Datum" in ret or any("Datum" in a for a in args):
        return "RESIDUE:datum-internal"
    return None


def write_ledger(path, catalog, shapes):
    """The complete partition of the public surface, one line per function.

    Committing the ledger rather than the emitted operators is what makes a
    newly surfaced MEOS function impossible to drop silently: an operator the
    generator covers moves to GENERATED and the diff shows it, and one nothing
    covers appears as a new GAP line and fails the drift check.
    """
    sigs = catalog_sigs(catalog)
    facts = catalog_candidates(catalog)
    rows, tally = [], collections.Counter()
    for fn in sorted(facts):
        ret, args = sigs.get(fn, ("", ()))
        bucket = None
        if not reachable_header(facts[fn]["file"]):
            # nothing can call it, so no shape may claim it
            rows.append(f"RESIDUE:internal-header\t{fn}")
            tally["RESIDUE"] += 1
            continue
        for name, cls in shapes:
            try:
                if cls(fn, ret, args):
                    bucket = f"GENERATED:{name}"
                    break
            except Exception:
                continue
        if bucket is None:
            bucket = _residue_reason(fn, ret, args, facts[fn]) or "GAP"
        rows.append(f"{bucket}\t{fn}")
        tally[bucket.split(":")[0]] += 1
    with open(path, "w") as fh:
        fh.write(LEDGER_PREAMBLE)
        fh.write("# MobilityNebula coverage ledger — every public MEOS function in exactly\n")
        fh.write("# one bucket. Regenerate with build_descriptor.py --ledger tools/codegen/coverage-ledger.txt.\n")
        for r in rows:
            fh.write(r + "\n")
    return tally, len(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shapes", default=",".join(SHAPES),
                    help="comma-separated SHAPE names to apply (order = match priority; "
                         "default: every shape of SHAPES, in its order)")
    ap.add_argument("--out", help="descriptor JSON output path")
    # The catalog tools/refresh.conf's CATALOG_DEST stages, as #main of
    # check_no_hand_meos_facts.py reads it
    ap.add_argument("--catalog", default=str(Path(__file__).resolve().parent / "meos-idl.json"),
                    help="composed meos-idl.json; the single input — signatures "
                         "and the candidate surface are both read from it "
                         "(default: tools/codegen/meos-idl.json)")
    ap.add_argument("--ledger", default=None,
                    help="write the complete public-surface partition to this path")
    a = ap.parse_args()
    if not Path(a.catalog).is_file():
        sys.exit(f"no catalog at {a.catalog}: tools/refresh-from-master.sh stages the meos-idl.json of MEOS_COMMIT there")

    if not a.out and not a.ledger:
        ap.error("nothing to write: pass --out, --ledger, or both")

    load_catalog(a.catalog)
    sys.stderr.write(f"catalog: loaded {len(_CATALOG)} sqlfn entries from {a.catalog}\n")

    shape_names = a.shapes.split(",")
    if a.ledger:
        tally, total = write_ledger(a.ledger, a.catalog,
                                    [(n, SHAPES[n]) for n in shape_names])
        sys.stderr.write(f"ledger: {total} public function(s) -> {a.ledger}\n")
        for k in sorted(tally):
            sys.stderr.write(f"   {k:<12}{tally[k]}\n")
        if not a.out:
            return

    sigs = catalog_sigs(a.catalog)
    facts = catalog_candidates(a.catalog)
    gap = {fn for fn, f in facts.items() if reachable_header(f["file"])}
    shapes = [SHAPES[s] for s in shape_names]

    ops, unmatched = [], []
    for fn in sorted(gap):
        if fn not in sigs:
            continue
        ret, args = sigs[fn]
        for cls in shapes:
            d = cls(fn, ret, args)
            if d:
                ops.append(d)
                break
        else:
            unmatched.append(fn)

    # the operand builder travels WITH the operator, so the emitter needs no
    # table of how each temporal type is constructed
    for d in ops:
        spec = _DERIVED_INPUTS.get(d.get("input_type"))
        if spec:
            d["input_spec"] = spec

    json.dump({"_comment": f"codegen descriptor; shapes={a.shapes}", "operators": ops},
              open(a.out, "w"), indent=2)
    sys.stderr.write(f"emitted {len(ops)} operator descriptor(s) -> {a.out}\n")
    sys.stderr.write(f"(gap functions present in sig-dump but unmatched by these shapes: "
                     f"{len([f for f in unmatched if f in sigs])})\n")


if __name__ == "__main__":
    main()
