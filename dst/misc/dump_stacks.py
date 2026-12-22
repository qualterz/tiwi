r"""Write a compact call-tree profile of tiwi-dst from `cargo flamegraph --post-process`.

Input (stdin): profiler collapsed stacks, one verbose call path per line.

Output (`flamegraph.txt`): the profile as a call tree. One line per node:

    dst::main 169139
     dst::run_batch 169001
      dst::engine::step_viewers 80000
       !str0m::session::Session::poll_output 30000

One leading space per call level, then `name count`. Children follow their parent and
are sorted hottest first, so each line's prefix is the call path. `count` is profiler
samples through that frame; self samples = count minus the sum of its children's counts.

Tiwi frames keep their `tiwi_dst::`/`tiwi_daemon::` path (shown as `dst::`/`daemon::`).
Foreign frames (str0m, parquet, zstd, std, ...) are KEPT so library work lands on its
real caller instead of inflating the nearest tiwi frame's self time; they are marked with
a leading `!`. A run of consecutive foreign frames collapses into its first frame, so
str0m/parquet internals aggregate under the tiwi caller rather than exploding the tree
with one node per internal call path. Consecutive duplicate tiwi frames are collapsed.

With `--deep`, foreign frames are kept individually instead of collapsed: str0m/parquet
internals become visible in the tree (at the cost of many more nodes), which is what
attributes cost *inside* library code. Deep runs write `flamegraph-deep.txt` instead of
`flamegraph.txt` so a collapsed report is never overwritten.

Stdout must stay pure profiler data (`cargo flamegraph` feeds it back to render the
SVG), so the report goes to stderr.

Usage:
    cargo flamegraph --profile dst --post-process "python misc/dump_stacks.py" -- -d 60 -c 1
    cargo flamegraph --profile dst --post-process "python misc/dump_stacks.py --deep" -- -d 60 -c 1
"""

import sys

CRATES = {"tiwi_dst::": "dst::", "tiwi_daemon::": "daemon::"}


def strip(frame):
    """Profiler frame -> bare Rust path.

    Input frames look like ``tiwi-dst.exe`str0m::session::Session::poll_output``.
    Split on the LAST backtick so the exe path is dropped but a frame that itself
    contains ``::`` is preserved, then cut generics/addresses/offsets.
    """
    tick = frame.rfind("`")
    if tick >= 0:
        frame = frame[tick + 1:]
    for marker in ("+0x", "<", "("):
        at = frame.find(marker)
        if at >= 0:
            frame = frame[:at]
    return frame


def shorten(path):
    """Bare Rust path -> short name, with `!` marking a foreign (non-tiwi) frame.

    Foreign frames keep their path so str0m/parquet/zstd cost appears under its caller;
    generics are cut by `strip` and impl/closure segments are dropped for readability.
    """
    for prefix, short in CRATES.items():
        if path.startswith(prefix):
            parts = [p for p in path[len(prefix):].split("::")
                     if not p.startswith(("impl$", "closure$", "closure_env$"))]
            return short + "::".join(parts)
    parts = [p for p in path.split("::")
             if not p.startswith(("impl$", "closure$", "closure_env$"))]
    name = "::".join(parts)
    return "!" + name if name else None


def build_plan(frames, deep=False):
    """Stack frames -> list of node names to emit, in order.

    Tiwi frames are always kept. In default mode a run of consecutive foreign frames
    collapses to its first frame so str0m/parquet internals aggregate under the tiwi
    caller instead of exploding the tree with one node per internal call path. In
    `deep` mode every foreign frame is kept, making str0m/parquet internals visible in
    the tree. Consecutive duplicate frames are collapsed in both modes.
    """
    plan = []
    run_active = False
    for frame in frames:
        name = shorten(strip(frame))
        if name is None:
            continue
        if name.startswith("!"):
            if deep:
                if not plan or plan[-1] != name:
                    plan.append(name)
            elif not run_active:
                plan.append(name)
                run_active = True
            # default mode: later foreign frames merge into the run root
        else:
            run_active = False
            if not plan or plan[-1] != name:
                plan.append(name)
    return plan


def main():
    deep = "--deep" in sys.argv[1:]
    output = "flamegraph-deep.txt" if deep else "flamegraph.txt"
    data = sys.stdin.buffer.read()

    roots = {}
    total = 0
    tiwi_total = 0

    for line in data.decode("utf-8", errors="replace").splitlines():
        at = line.rfind(" ")
        if at <= 0:
            continue
        try:
            samples = int(line[at + 1:])
        except ValueError:
            continue
        total += samples

        plan = build_plan(line[:at].split(";"), deep)
        if not plan or all(n.startswith("!") for n in plan):
            continue  # no tiwi frame in this stack
        tiwi_total += samples

        node = roots
        for name in plan:
            entry = node.setdefault(name, {"count": 0, "children": {}})
            entry["count"] += samples
            node = entry["children"]

    lines = []
    depth_max = 0

    def emit(mapping, depth):
        nonlocal depth_max
        depth_max = max(depth_max, depth)
        for name, entry in sorted(mapping.items(),
                                  key=lambda kv: (-kv[1]["count"], kv[0])):
            lines.append(f"{' ' * depth}{name} {entry['count']}")
            emit(entry["children"], depth + 1)

    emit(roots, 0)

    mode = "deep: foreign frames kept" if deep else "collapsed: foreign runs merged"
    header = (f"# total {total} tiwi {tiwi_total} depth {depth_max} "
              f"nodes {len(lines)} -- indent 1 space per call level, "
              f"count = samples through frame, ! = foreign frame, {mode}")
    report = "\n".join([header] + lines) + "\n"

    with open(output, "w", encoding="utf-8") as fh:
        fh.write(report)
    print(report, file=sys.stderr)

    sys.stdout.buffer.write(data)


if __name__ == "__main__":
    main()
