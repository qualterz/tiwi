## User Interaction

- In every mode, explicitly state any workaround you use or propose (why, implications).

## Code Design

- Choose simple, idiomatic, concrete, flat code over premature abstractions, traits, or one-off helpers.

## Rust Styleguide

### Declarations Order

1. Preserve existing order when editing a file.
2. Order new items essentials first, complementary last, by visibility (`pub` > `pub(crate)` > private).
3. Keep supporting types adjacent to the primary type that uses them.

## Git Commit Conventions

Write commits as a compact index over `git show` so future sessions avoid unnecessary work.
Ground every claim in `git diff --staged` and session context.
Refer to primary declarations with exact backticked identifiers.

- **Title:** Single concise imperative line stating the intent.
- **Overview (omit if the title suffices):** High-level mental model of the change, connecting the primary declarations.
- **Decisions (omit if none):** Bullets for choices and constraints not inferable from the change.
