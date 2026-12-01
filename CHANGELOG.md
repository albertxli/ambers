# Changelog

All notable changes to ambers are documented in this file.

## [Unreleased]

- Install: the Windows line is now `irm https://raw.githubusercontent.com/albertxli/ambers/main/install.ps1 | iex`, typed into PowerShell. The line documented before, `powershell -NoProfile -ExecutionPolicy ByPass -c "irm ... | iex"`, is refused by Windows Defender, which takes that command line for a trojan's (`Trojan:Win32/Commando.B!ml`); PowerShell then starts it a second time in a way that cuts the script into lines, and the install ends in `Invoke-Expression : Cannot bind argument to parameter 'Command'`. `install.ps1` now runs in a scope of its own, so it leaves no setting behind in the window, and `am` works in that same window afterwards
- Install: `install.sh` (macOS, Linux) puts the folder on your PATH itself, as the Windows script always did: when `~/.local/bin` is not on it, one line is added to your shell's start-up file (`~/.zshrc` for zsh, `~/.bashrc` for bash on Linux, `~/.profile` or the bash login file on a Mac), so `am` works in the next terminal window without a step by hand. If `~/.zshrc` cannot be written to (it can belong to root after something was installed with `sudo`), `~/.zprofile` is used. Running the script again adds nothing twice; `AMBERS_NO_MODIFY_PATH=1` leaves the files alone
- Docs: the README and `docs/cli.md` say how to get the command line by what you use (`uv tool install ambers` with uv, the standalone CLI without Python) with a table of what each way gives, install commands that copy without comment lines, and a section on `am open`

## [0.6.0] - 2026-11-17

- Viewer: a bar under the grid in Data View shows the highlighted cell in full, wrapped over up to three lines, as Variable View already did; `v` hides or shows it in both views
- Viewer: columns can be resized. `[` and `]` make the current column narrower or wider, `w` widens it to the room the window has (again: back to its own width), and the right edge of a column in the header line can be dragged with the mouse
- Viewer: the side panels (one respondent's answers, a variable's value table) can be resized with `-` and `+` or by dragging their left border
- Viewer: marks in the header line show where a column's edge can be dragged; the one being dragged is highlighted
- Viewer: the frame keeps a margin from the window's edge (dropped below 60 × 16), and the Dracula background is painted inside the rounded frames only, not as a sharp rectangle over the whole window
- Viewer: the bottom border of Data View no longer repeats the variable's name and label while the full-text bar above it shows them

- Add `ambers open <FILE>` (`am open`), in development: it serves a file to your browser from a small server on `127.0.0.1` and opens the address. The page asks for the rows it shows, so the data stays on the machine and a file of any size opens at once. The server answers only requests that carry its random token and come under its own host name; it stops on Ctrl+C or about three minutes after the last page is closed (`--keep-alive` to keep it); a second `am open` hands its file to the server already running instead of starting another; and a file is closed as soon as it has loaded, so it can be moved or replaced while it is shown. `--port`, `--no-browser`, `--limit N` and `--memory GB` are available. The page has a Data View so far: a grid that keeps only the rows and columns near the screen in the page (first cells in about 0.2 s on a 5.4 GB file, while it loads), value labels / codes / both, keyboard movement, resizable columns, the selected cell in full with a Copy button, and live loading progress. A Variable View is still to come. Fonts are bundled; the page requests nothing from outside the machine
- `ambers open`: a filter bar above the grid. A condition is built in three steps (a column, found by name or label; a condition; a value, with the column's most frequent matching values suggested) and shown as a chip that can be changed or removed; several conditions match all or any. Conditions: equals, not equal, greater / less than (or equal), contains, does not contain, starts with, ends with, Like and iLike patterns (`%`, `_`), is empty, is not empty. A labelled number is found by its label or its code; a missing value matches only "is empty" (so "not equal 99" leaves out rows with no answer, unlike the typed `!=99` of `ambers view`). The rows are filtered on the server: on a 5.4 GB file a condition on a text variable answers in under a tenth of a second
- `ambers open`: "Columns" chooses which variables the grid shows, with a search; blocks of cells are selected by dragging, Shift+click or Shift+arrows and copied with Ctrl+C or "Copy range" as tab-separated text for a spreadsheet (up to 50,000 cells); "Keyboard shortcuts" (or `?`) lists the keys. The Compact / Comfortable switch is gone: rows have one height
- `ambers open`: a Variable View beside the Data View ("Data" and "Variables" at the top; each view stays as it was left). One row per variable: name, type, label, value labels, valid and missing cases, the label check (unlabelled values, duplicate labels), print format, measure and user-missing values. Search by name, label or value label; list one type or what the label check found; sort by any column; select and copy cells
- `ambers open`: the value distribution of a variable (`⋯` in its Values cell): valid, missing and total cases, then every code or distinct value with its count and shares, searched, sorted and paged on the server, with "Copy table". On a 5.4 GB file a text variable with 79,065 distinct values opens in under a second
- `ambers open`: a card on every column header (rest the pointer on it) with the variable's label, value labels, storage and format, measure, counts and label check; columns resize from the keyboard too (arrow keys on a header's edge, Enter to reset); Labels / Codes / Both is a sliding switch, and Both now shows the label with the stored value beside it as a tag (copied as `Male (1)`); the strip under the grid says which stored code a label stands for
- `ambers open`: when the server has stopped, the page says so with the command that brings it back (`am open "<the file>"`) and a button to copy it. When ambers runs again the page reconnects by itself, on the same file if the new server has it open, and otherwise goes to the files page instead of showing another file under the old name
- Fix: `ambers open` listens for Ctrl+C before it says "Press Ctrl+C to stop". A Ctrl+C in the instant between the two ended the process without removing the server's record
- Build: one wheel per platform. The Python bindings are built against Python's stable interface (abi3), so the same wheel serves Python 3.12 and every later version, where each version had its own before. Reading and writing measure the same (146 MB file 311 ms, 1.1 GB 381 ms, 5.4 GB 1.85 s, before and after); a lazy `scan_sav(...).collect()` on a file under 1 MB may take about 0.03 ms longer
- Build: wheels and the standalone `ambers` program for Intel Macs and for Linux on ARM (64-bit), beside Windows, Linux x86-64 and Apple Silicon. `install.sh` installs them
- Build: C code in the wheels and the standalone binary (the bundled allocator) is compiled for the same CPU baseline as the Rust code (`CFLAGS=-march=nehalem` on Linux). GitHub's `ubuntu-latest` became Ubuntu 26.04, whose C compiler targets x86-64-v3 by default: binaries built there had AVX2 in the allocator and would crash with an illegal instruction on older CPUs. No released version is affected; the instruction check in CI caught it
- Build: `scripts/check_wheel_isa.py` no longer counts `pextrb` (SSE4.1) and `andnps` (SSE) as above the baseline, and names the most frequent instructions when it fails
- Fix: a newer `ambers open` no longer mistakes a running server of another ambers version for a stopped one when the two describe themselves differently (it read more of the answer than the version)
- `ambers open` with no file, or with a folder, shows a files page: the `.sav` and `.zsav` files of that folder and its sub-folders with their rows and variables (read from each file's dictionary in the background), the files opened recently and the starred ones, with search and sorting. The page can list and open only files in that folder, files named on the command line and files opened before; any other path is refused, however it is spelled
- Front end: `web/` holds the page (TypeScript, React, Vite, Tailwind, built with Bun) in the open Dracula palette; `bun run build` writes it to `crates/ambers-web/dist/`, which the binary embeds when it is there. A binary built without it serves a basic built-in page and says so
- `ambers open --check` says whether a build includes the browser interface (exit code 0) or was built without the front end (1)
- Build: the front end is built before every wheel, the sdist and the standalone binaries (`.github/actions/build-frontend`), and the built page travels inside the sdist, so a wheel built from source has the browser interface without Bun. CI gains a job that runs the page's unit tests and drives the real page against the real server in a browser (Playwright), and the release workflow a job that builds a wheel from the sdist and checks the page is in it. The wheel's `ambers open` is tested to stop on Ctrl+C and when no page is in touch
- Rust: new internal crate `ambers-web` holds that server, its JSON API (`/api/v1/…`: datasets, variables, windows of rows with modes and filters, value tables) and the embedded page; the TypeScript types of the API are generated from the Rust structs into `web/src/api/generated/`, and a test fails when they are out of date
- Rust: new internal crate `ambers-dataset` holds what a viewer knows about a file, with no user interface code: background loading with the memory budget, `Dataset` (rows, cells, cached types and counts, label checks, row filters), cell formatting, the filter grammar and value tables. The terminal viewer now sits on it; its behaviour is unchanged. It is the base for the browser viewer (`am open`) being built
- Rust: `ambers-dataset` cells say which stored value a label stands for (`Cell::code`, `Column::cell_apart`), the label audit is available as numbers (`Dataset::label_audit`), and a value table has its totals (`Detail::totals`)
- Rust: `ambers-dataset` gains filter conditions beside the typed grammar (`filter::Operator`, `Condition`, `Kind`, `Matcher::from_condition`, `Dataset::passing_any`), and value tables carry each value's plain label
- Front end: the grid's columns are held by TanStack Table 9 (sizes, resizing, which variables are shown); the rows stay on the server
- Docs: `docs/decisions/` records significant decisions (workspace layout, generated API types, front-end assets in the sdist, the open Dracula palette, local server security, Vite with Bun, the server's lifecycle, the browser filter's conditions, TanStack Table for columns with rows on the server, value distributions served by the page)
- Docs: the README's command-line section is now a short tour (install, `am info`, `am view`) that links to `docs/cli.md` for the details
- Docs: the Windows install line now passes `-NoProfile`, so a PowerShell profile that fails to load (for example a prompt theme started from a Git Bash shell) no longer prints an error before the install

## [0.5.0] - 2026-11-12

- Add the `ambers` command line (short alias `am`) with `ambers info <FILE>`: a summary table (file, label, shape, size, compression, encoding, creation time, status, damage warnings) and a table of variables with name, type (`categorical` / `numeric` / `text` / `date`, as in `ambers.codebook()`) and label. The summary's border is green for a clean read, yellow when the reader recorded warnings and red when the file cannot be read; the `Status` row carries the same in text and colour is dropped when the output is piped. By default the first 10 and last 5 variables are listed; `--head N` / `--tail N` list only those, `--counts` reads the data once and adds valid (`N`) and `Missing` counts per variable, and `--rows N` adds the first N data rows. It ships two ways running the same code: standalone binaries attached to each GitHub Release (Windows, Linux musl, macOS Apple Silicon; no Python or C runtime needed) and console scripts installed with the Python wheel
- Add `ambers view <FILE>` (`am view`): a full-screen data viewer in the terminal, in the style of SPSS's Data View. Scroll with the arrow keys or `h j k l`; Tab switches every cell between value labels, stored codes and both; Enter opens a panel with one respondent's answers; `i` opens a Variable View that describes each variable as `ambers.codebook()` does (type `categorical` / `numeric` / `text` / `date`, label, labelled values, valid and missing counts); Enter there opens a side panel with the variable's full label and every value with its count and share (for text, numeric and date variables too: every distinct value, sorted); `c` copies the highlighted cell in full, in both views; `C` or `t` copies the open side panel (the value table, or one respondent's answers) as tab-separated columns ready for a spreadsheet. A bar under the variable list shows the highlighted cell's text in full. `/` filters the rows by the current column as you type (`jap` contains, `=Japan` or `=3` exact, `!=`, `>30` `>=` `<` `<=`, `=.` for missing, `japan|france` for either; labels and codes both match; filters on several columns stack), `=` keeps the rows with the current cell's value, and `/` in Variable View searches the variables by name or label. The mouse works throughout: the wheel scrolls, Shift+wheel or Alt+wheel scrolls sideways, a click selects a cell. Shift+arrows (or `{` `}` `<` `>`) move 50 rows or columns at once; Ctrl+arrows (or `g` `G` `0` `$`) jump to the first or last row and the far left or right. The row numbers and, optionally, the first variable stay in place while scrolling. The first screen shows at once and the file loads in the background; loading stops when the data would take more than half of the machine's free memory (`--memory GB` sets the budget, `--limit N` a row count), and the viewer stays responsive while a multi-gigabyte file loads. Incomplete labels are made visible: unlabelled values are highlighted, codes sharing a label are told apart, user-missing values are dimmed, and the checks of `ambers.validate()` run live and are reported per variable. Colours: the Dracula palette, or `--theme terminal` for the terminal's own; `NO_COLOR` is respected
- Rust: `ambers-codebook` gains the codebook core on Arrow, matching Python field by field: `types` (variable type detection), `profile::Profiler` (valid / missing / unique / labelled counts and per-value counts, fed batch by batch so it works on streamed files), and `validate::unlabeled_values` / `validate::duplicate_labels`. Python's `ambers.codebook()` and `ambers.validate()` are unchanged (the crate is still unpublished)
- The repository is now a Cargo workspace: `crates/ambers` (the engine, published as `ambers`), `crates/ambers-py` (PyO3 bindings), `crates/ambers-cli` (the CLI) and `crates/ambers-codebook` (skeleton for the coming codebook and validation work). The Python API and the Rust API of `ambers` are unchanged
- **Rust, breaking:** the `ambers` crate no longer has a `python` feature and no longer enables Arrow's `ffi` feature. The bindings moved to their own crate; if you relied on `arrow/ffi` being switched on through `ambers`, enable it on your own `arrow` dependency
- Add one-line installers for the standalone command: `install.sh` (macOS, Linux; `curl -LsSf https://raw.githubusercontent.com/albertxli/ambers/main/install.sh | sh`) and `install.ps1` (Windows). They fetch the program for the machine from the latest release into `~/.local/bin` or `%LOCALAPPDATA%\ambers\bin`, without administrator rights
- Docs: `docs/cli.md`, a guide to the command line: every command and option, the viewer's keys, filtering, copying, and task recipes
- Docs: the guides moved to `docs/` (`metadata.md`, `apply_labels.md`, `validate.md`, `warnings_and_errors.md`)
- Tests: small synthetic fixtures are committed under `tests/data/` and run in CI; Rust tests that use the private `test_data/` files can be made to fail instead of skip with `AMBERS_REQUIRE_TEST_DATA=1`

- Docs: `apply_labels.md` describes read-time labeling in other libraries generically, without naming a specific library

## [0.4.7] - 2026-11-05

- Fix GitHub issue #6: PyPI wheels crashed on import with SIGILL ("illegal hardware instruction") on Linux and 0xC000001D on Windows on CPUs without AVX-512. The repo's `.cargo/config.toml` set `target-cpu=native`, so each wheel was compiled for whatever CPU its GitHub runner had; which Python versions crashed was luck (0.4.6: Linux py3.12/3.14, Windows py3.12/3.13). Wheels now target `x86-64-v2` (any x86-64 CPU since ~2009) and `apple-m1`; `target-cpu=native` is no longer in the repo. Reads benchmark identical to native builds; writes ~4-5% slower
- Linux wheels are now `manylinux_2_17` (glibc 2.17+) instead of `manylinux_2_34`, so Ubuntu 20.04, RHEL 8 and Debian 11 get a prebuilt wheel instead of a source build
- Release gate: `release.yml` now runs preflight (tag = Cargo.toml = pyproject.toml version, CHANGELOG heading) → build → verify → publish. Verify checks every wheel's instructions against the CPU baseline (`scripts/check_wheel_isa.py`), runs the Linux wheel on an emulated Nehalem CPU (Intel SDE), and installs and runs each built wheel (`tests/smoke_wheel.py` + synthetic tests) on Linux, Windows and macOS (Apple Silicon) × Python 3.12-3.14 plus Debian 11. Publishing only happens for tags and only if all checks pass; a manual run is a dry run
- CI builds wheels on all three OSes with the release CPU flags and runs the smoke test and instruction check on every push

## [0.4.6] - 2026-10-07

- Fix GitHub issue #5: on code-page encoded files (windows-1250 and every other mapped code page) variable names, long names, MR-set names/labels/counted values, variable attributes, long-string record names and the file label were decoded as UTF-8 before the file's encoding was known, turning accented characters into U+FFFD and truncating or panicking in the MR-set parser. All dictionary text now stays raw bytes until `resolve_dictionary` decodes it once with the file encoding. Fixes a related false "duplicate variable name" error for names differing only by an accented letter. UTF-8 files and data columns are unchanged

## [0.4.5] - 2026-10-07

- Add `warnings_and_errors.md`, a catalogue of every reader warning finding and error message with meaning and remedy, and a "Warnings and Errors" section at the end of the README

- Fix GitHub issue #4: a variable record whose type field is not 0, 1-255 or -1 is rejected (`InvalidVariable`); a garbage width of hundreds of millions made every row walk millions of string segments (seconds for a 4 KB file, now milliseconds). Negative values other than -1 are tolerated as continuation slots with a finding, since SPSS opens such files
- Fix GitHub issue #3: sizes declared by the file are checked before allocating. `read_bytes` refuses requests larger than the file, a variable may declare at most 3 missing values, buffer capacities are capped by the bytes actually present, and cold reservations are capped. Fuzzer files that requested 1-7 GB now fail or read in milliseconds without touching memory
- Date/time values outside years 1-9999 (or non-finite) are set to null and reported as a finding instead of being stored as saturated values that made Polars panic on display
- **Behaviour change (issue #1 follow-up):** a header row width that disagrees with the variable list is now a finding instead of an error, matching SPSS which ignores that field; the variable list is used. Duplicate variable names are now rejected with `InvalidDictionary` (SPSS rejects them too)
- Very-long-string declarations with an impossible width or more segments than variables remain are ignored with a finding
- Add file-damage warnings: when a file's header disagrees with its contents (declared row count vs rows read, compression bias other than 100, missing row width), `read_sav`/`scan_sav`/`read_sav_meta` emit `ambers.CorruptFileWarning` and list the findings in `SavFile.warnings` and `SpssMetadata.warnings` (also in `meta.schema["warnings"]` and `meta.summary()`). The data is still read exactly as stored, never silently corrected. Rust: new `SpssMetadata::warnings`; `read_sav` now returns metadata cloned after the read so it carries data-time findings
- Fix GitHub issue #2: a header declaring 0 cases while data follows made the reader write past a zero-length row buffer in release builds (process crash). The header case count is now only a capacity hint floored at one row, and the bounds check guarding the decompressor's unsafe writes is unconditional (`SpssError::Internal`) instead of debug-only. Such files now read the rows actually present, matching SPSS (the reporter's file: 5 rows). Legitimately empty files no longer trip a debug assertion. No change for files with a positive case count
- Fix GitHub issue #1: row width is now derived from the dictionary's type 2 records instead of the header's `nominal_case_size`. A file whose header disagrees with its dictionary is rejected with `invalid dictionary: header declares N slots per case but the dictionary defines M` (SPSS and pyreadstat reject such files too). Previously the mismatch caused an out-of-bounds read and returned garbage columns. A header value of 0 or -1 is tolerated, as some writers store that. No change for valid files (verified byte-identical output on all local test files)
- Add `SpssError::InvalidDictionary`
- Add `tests/test_malformed.rs` and `tests/test_malformed.py` (synthetic header/dictionary mismatch fixtures); Python test added to CI

## [0.4.4] - 2026-09-18

- Fix `FutureWarning: from_arrow(<ArrowStreamExportable>) will return a Series` emitted by `read_sav()` and `scan_sav()` on Polars >= 1.44 — Arrow streams are now converted with `pl.DataFrame()` (available since Polars 1.3, which remains the minimum)
- Polars 2.0 compatibility: `read_sav()`/`scan_sav()` no longer break when `pl.from_arrow()` returns a Series; `codebook()` type detection casts before `is_in()` to satisfy 2.0's strict coercion. Full Python test suite passes on Polars 1.40, 1.44.2 and 2.0.0rc1
- Add `tests/test_polars_compat.py` (eager, lazy, and multi-batch conversion with FutureWarning treated as error); added to CI

## [0.4.3] - 2026-04-30

- Add `codebook(df, meta)` — generate a Polars DataFrame data dictionary documenting every variable and its values
- Two views: `view="variables"` (default, one row per variable) and `view="values"` (one row per value)
- 5-way variable type detection: single-select, multi-select, numeric, text, date — with full multi-select tiers (MR sets, binary patterns, sibling series, generic binary)
- `values_format=` controls the variables-view `values` column: `"string"` (default, newline-joined `"1=Low\n2=Medium"`) for clean marimo HTML and Excel rendering; `"struct"` for `List[Struct{value_code, value_label}]` with `.explode().unnest()` workflows
- `include_meta=True` adds `variable_measure` and `variable_format` columns to the values view
- `columns=` and `exclude=` filtering combinable
- Strict validation: rejects unknown `view` values; rejects `values_format` with `view="values"`
- 40 tests; integration verified on real SPSS files

## [0.4.2] - 2026-04-07

- Add `validate(df, meta)` — check value label quality: unlabeled values (error) and duplicate labels (warning)
- `ValidationReport` with `is_valid`, `errors`, `warnings`, `raise_if_invalid()`, `to_frame()`
- Repr truncation: max 10 issues shown, long messages shortened, box width capped at 80 chars
- Shared pure helpers between `validate()` and `apply_labels()` (logic/policy separation)
- `columns` + `exclude` can be combined in `validate()` (lenient), stay mutually exclusive in `apply_labels`/`apply_missing` (strict)
- Add `validate.md` documentation with full API reference and examples
- 29 tests covering all checks, filtering, repr truncation, and shared helper consistency

## [0.4.1] - 2026-04-07

- Add `apply_missing(df, meta)` — nullify SPSS user-defined missing value codes (discrete, range, range+discrete)
- Add `exclude=` parameter to both `apply_labels` and `apply_missing` — skip specific columns, mutually exclusive with `columns=`
- 35 new tests: 28 for apply_missing (all SPSS missing value combinations), 7 for exclude parameter
- Add `test_apply_missing.py` to CI pytest

## [0.4.0] - 2026-04-07

- **Modularity refactor:** split `src/python/mod.rs` (2,299 LOC) into 5 focused submodules: `conversions.rs`, `metadata.rs`, `diff.rs`, `io.rs`, and thin `mod.rs`
- **Python package cleanup:** slim `__init__.py` (432 → 18 LOC) to thin re-exports; implementation moved to `_containers.py` and `_io.py`
- Add `apply_labels()` with three output modes: `"enum"` (default), `"string"`, `"enum_null"`
- Dtype-aware label application: Enum for numeric columns, pass-through for string columns
- Add 42 tests for `apply_labels`: output modes, dtype-aware behavior, error handling, LazyFrame
- Add Python pytest step to CI: apply_labels, metadata_api, writer_issues
- Fix CI: make test_paths import conditional in conftest.py
- No public API changes, no performance impact

## [0.3.9] - 2026-04-05

- Add `source`, `shape`, `file_size`, `read_time`, `compression` fields to `SavFile`
- Add box-drawing `__repr__` for `SavFile` with file info, timing, and shape
- Attribute names and repr labels are 1:1 consistent (e.g. `sav.read_time` displays as "Read time")
- `SavFile` fields default to `None` for forward-compatible in-memory construction

## [0.3.8] - 2026-04-05

- Add `SavFile` Generic dataclass: `read_sav()` and `scan_sav()` now return `SavFile` with `.data` and `.meta` attributes instead of bare tuples
- Rename `read_sav_metadata()` to `read_sav_meta()` for API consistency
- Add custom `__repr__` for `SavFile` — compact summary in Jupyter/REPL
- **Breaking:** `df, meta = am.read_sav(...)` tuple unpacking no longer works; use `sav = am.read_sav(...)` then `sav.data` / `sav.meta`
- Add `uv`-only Python environment rule to project guidelines
- Add `notebook_test/` to `.gitignore`

## [0.3.7] - 2025-02-24

- Fix ZSAV writer: 3 bugs causing SPSS to crash on all ambers-written .zsav files
  - ZTrailer bias field: write -100 (negative) per PSPP spec, was incorrectly +100
  - ZTrailer block uncompressed_offset: start at zheader file position per PSPP/ReadStat, was incorrectly 0
  - Subtype 3 compression_code: always write 1 per PSPP spec, was incorrectly writing actual compression value
- Fix reader subtype 21 (long string value labels): add missing var_width field parse
- Fix writer subtype 21: use long_name instead of short_name, pad values to var_width per SPSS spec
- Add format/type mismatch validation: reject string format on numeric column and vice versa
- Add 36 writer stress tests (pyreadstat issues #267, #119, #264)
- Add CI workflow (fmt, clippy, test on Linux/Windows/macOS + Python smoke test)
- Add unit tests for arrow_convert and scanner modules (15 new tests)
- Add overflow protection: AllocationTooLarge error, 2 GB pre-allocation cap, 16 GB zlib guard
- Split writer.rs (2,930 lines) into writer/{mod, layout, records, data, tests} submodules
- Add fail-fast validation: `validate_write_inputs()` catches metadata errors before data processing
- Add Python-side early metadata validation before PyCapsule consumption
- Stream zlib decompression block-by-block instead of all blocks upfront (lower peak memory)
- Add BytecodeDecompressor checkpoint/restore for streaming support
- Fix 29 clippy warnings across codebase
- Fix CI Python smoke test to use `maturin build` instead of `maturin develop`
- Use uv instead of pip in CI for faster dependency installs
- Update write benchmark results: 6–41x faster than pyreadstat (up from 4–20x)
- Remove Co-Authored-By trailers from git history

## [0.3.3] - 2025-02-21

- Add compression field to `meta.schema` and reorder schema fields
- Fix VLS last segment width to match SPSS spec (ReadStat compatibility)

## [0.3.2] - 2025-02-19

- Optimize writer performance and redesign compression API
- Add NumPy-style docstrings to `.pyi` type stubs for IDE documentation

## [0.3.1] - 2025-02-17

- Fix variable attributes using long names in subtype 18
- Fix subtype 22 format for SPSS-compatible long string missing values
- Fix string missing values on long strings (width > 8) for SPSS compatibility
- Fix MR set double-`$` prefix and mixed-type missing values bugs

## [0.3.0] - 2025-02-14

- **Milestone 3: SAV/ZSAV Writer** — full roundtrip support
- `write_sav()` and `write_sav_to_writer()` in Rust
- Python `ambers.write_sav()` with auto-detect compression from extension
- All three compression modes: uncompressed, bytecode, zlib
- SpssMetadata construction API: `SpssMetadata()` constructor, `update()`, `with_*()` methods
- Variable attributes read and write (subtype 18)
- Variable roles read and write (subtype 18 `$@Role`)
- Subtype 19 (MRSETS2) support for modern SPSS MR set definitions
- Python roundtrip tests and write benchmarks
- Fix VLS segment count formula and ghost name leaking
- Fix A254→A256 format bug

## [0.2.6] - 2025-02-08

- Fix VLS segment assembly: use 255 bytes per segment, not 252

## [0.2.5] - 2025-02-07

- Tiled parallel column processing for wide files (>12 KB row width)
- Bias LUT optimization: pre-computed 2 KB lookup table for bytecode decompression
- Unsafe pointer copies and unchecked f64 reads in hot path

## [0.2.4] - 2025-02-06

- Unified columnar pipeline: decompress bytecode directly to raw buffer
- Eliminate intermediate `SlotValue` representation

## [0.2.3] - 2025-02-05

- Cap uncompressed chunk size to 256 MB for cache-friendly large file reads
- Switch to zlib-rs backend for faster zlib decompression
- Add mimalloc allocator for Python builds
- Direct-write decompression, zero-fill avoidance

## [0.2.2] - 2025-02-04

- Add `columns`, `n_rows`, `row_index_name`, `row_index_offset` params to Python `read_sav()`/`scan_sav()`

## [0.2.0] - 2025-02-03

- Arrow temporal types: DATE→Date32, DATETIME→Timestamp(us), TIME→Duration(us)
- Wkday/Month stay Float64 (not temporal)
- Temporal conversion in `finish()` post-processing (not in hot path)

## [0.1.8] - 2025-02-02

- Optimize large uncompressed file performance: 2.3x faster on 5.4 GB files

## [0.1.7] - 2025-02-01

- Six performance optimizations to beat polars_readstat on all file sizes:
  - Bytecode match reorder (1..=251 first)
  - `Cow<str>` string decoding (zero-copy UTF-8)
  - Bulk I/O for uncompressed (single `read_exact` per row)
  - VLS segment pre-compute
  - Smart string capacity
  - StringViewArray with deduplication
- `scan_sav()` LazyFrame with `register_io_source`
- Direct-to-columnar builders (StringViewBuilder, Float64Builder)
- Drop PyArrow runtime dependency — PyCapsule-only data transfer

## [0.1.6] - 2025-01-31

- Revamp README benchmarks

## [0.1.5] - 2025-01-30

- Initial public release on crates.io and PyPI
- **Milestone 1:** SPSS .sav/.zsav reader (all compression modes)
- **Milestone 2:** PyO3 Python bindings with Polars DataFrame output
- `read_sav()`, `scan_sav()`, `read_sav_metadata()` API
- Full SpssMetadata with 22 fields
- Streaming `SavScanner` with column projection and row limits
