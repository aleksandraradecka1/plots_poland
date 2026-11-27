## Agent skills

### Issue tracker

Issues and specs live as local markdown files under `.scratch/<feature>/` in this repo. See `docs/agents/issue-tracker.md`.

### Triage labels

The five canonical triage roles use their default strings: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context repo: `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.

## Python code conventions

Apply to all new and substantially edited code. Existing files are grandfathered: do not refactor them solely to comply.

### Configuration

- No constants in Python files: put all domain values and magic numbers — URLs, column names, paths, EPSG codes, thresholds, plot styling, output settings — in `apartment_prices/config`.
- Organize large configs into capitalized top-level sections (e.g. `MODEL:`, `WFS:`, `PATHS:`); capitalize sections consistently even in small configs.
- Load YAML through a single typed loader using dataclasses and `yaml.safe_load`. Do not add a config library dependency.
- Keep purely structural Python values in code: module loggers, type aliases, the `if __name__ == "__main__":` guard, and control-flow literals such as `0`, `1`, `True`.

### Structure

- Organize code into cleanly structured classes/dataclasses rather than loose module-level functions.
- Put extra helper functions in `<topic>_utils.py` next to the topic they support.

### Docstrings

- Every module, class, function and method (including private helpers) has a docstring of exactly one line, in the imperative mood.
- No multi-line `Args:`/`Returns:`/`Attributes:` blocks; put unavoidable detail in a short inline comment instead.

### Typing

- Annotate every function signature and return type, including `-> None`.
- No bare `dict`, `list`, `tuple` or `Any` annotations; parameterize them (e.g. `dict[str, int]`).
- Prefer `X | None` over `Optional[X]`.

### Verification

- Add or update tests under `apartment_prices/tests` for new or changed logic.
- Run `uv run pytest` before reporting work as done.
- Do not add lint/type-check tooling configuration unless explicitly asked.
