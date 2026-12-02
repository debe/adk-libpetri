"""The nets the player at adk.libpetri.org shows, and the story each one tells.

A step fires a transition. For a split transition (``export.py``) the name
starts it and ``complete:<name>`` completes it, as in libpetri's
counterexamples. ``branch`` picks an xor branch, counted from 0 in the output
tree's order.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

HERO = Path(__file__).resolve().parents[1] / "readme_diagrams" / "hero"
PATTERNS = Path(__file__).resolve().parents[1] / "demos" / "patterns" / "yaml"


@dataclass(frozen=True)
class Step:
    fire: str
    text: str
    branch: int = 0


@dataclass(frozen=True)
class Showcase:
    slug: str
    title: str
    blurb: str
    svg: str
    """The README figure's name in ``docs/diagrams/svg``."""
    blueprint: Path
    story: tuple[Step, ...] = ()
    counterexample: str | None = None
    """The label of the violated claim whose counterexample the page replays."""


SHOWCASES: tuple[Showcase, ...] = (
    Showcase(
        slug="race_naive",
        title="A race, guarded the obvious way",
        blurb=(
            "Two ADK nodes answer the same question, and only the first answer may leave. "
            "The obvious guard commits only while nobody has won (`inhibit: [won]`). "
            "The net is deadlock-free, yet the verifier finds a run where two answers leave: "
            "a second commit starts while the first one's action is still in flight, before "
            "`won` is marked. libpetri's note on the counterexample says the Rust executor, "
            "which libpetri-py runs on, may start a transition again while its action runs. "
            "This commit's action (`emit`) is synchronous, so even there it never runs twice "
            "at once; with an asynchronous commit, libpetri-py can take this run."
        ),
        svg="hero-race-naive",
        blueprint=HERO / "race_naive.yaml",
        counterexample="one answer per turn",
    ),
    Showcase(
        slug="race",
        title="The race, guarded by a permit",
        blurb=(
            "The fix: `Race_Start` puts down one `permit`, and each commit consumes it. "
            "A second commit cannot start, in flight or not, so the verifier proves one "
            "answer per turn. Both branches start together, so the slow answer always lands "
            "and drains to `late`. The proof also covers a run where `won` holds the slow "
            "branch off, but no executor takes it."
        ),
        svg="hero-race",
        blueprint=HERO / "race.yaml",
        story=(
            Step(
                "Race_Start",
                "The question arrives on `userIn`. `Race_Start` starts both branches and puts "
                "down the one `permit`.",
            ),
            Step("Race_RunA", "The fast branch runs its ADK node and answers onto `done`."),
            Step(
                "Race_Commit",
                "`Race_Commit` starts: it takes the answer and the `permit`. Its action is in "
                "flight, so `won` is still empty.",
            ),
            Step(
                "Race_RunB",
                "The slow branch answers too, onto `done`. It started with the fast one, "
                "before `won` was marked.",
            ),
            Step(
                "complete:Race_Commit",
                "The commit lands: one answer on `eventOut`, and `won` is marked. The second "
                "answer waits on `done`, and no `permit` is left to commit it.",
            ),
            Step(
                "Race_Drop",
                "`Race_Drop`, at priority -10, reads `won` and sets the late answer aside on "
                "`late`. Only one answer left the net, on `eventOut`.",
            ),
        ),
    ),
    Showcase(
        slug="speculative_race",
        title="Pattern A: first wins, three branches",
        blurb=(
            "Three ADK nodes race; the first result commits by consuming the turn's one "
            "`racePermit` and marks `raceWon`. Branches not yet started are held off by "
            "`inhibit: [raceWon]`, and a branch in flight finishes and drains to "
            "`raceDiscarded`."
        ),
        svg="speculative-race",
        blueprint=PATTERNS / "yaml_race" / "root_agent.yaml",
    ),
    Showcase(
        slug="quorum",
        title="Pattern B: K of N",
        blurb=(
            "Five branches answer; `Quorum_Synthesize` takes exactly three results "
            "(`exactly: 3`), so K is in the topology. Late results drain once the quorum is met."
        ),
        svg="quorum",
        blueprint=PATTERNS / "yaml_quorum" / "root_agent.yaml",
    ),
    Showcase(
        slug="optimistic_commit",
        title="Pattern C: preference with a fallback",
        blurb=(
            "A cheap and a slow path start together. `Opt_Validate` routes the cheap answer to "
            "pass or fail, an xor, and exactly one of `Opt_CommitCheap` and `Opt_CommitSlow` "
            "commits. Fire `Opt_Validate` to choose the branch."
        ),
        svg="optimistic-commit",
        blueprint=PATTERNS / "yaml_optimistic" / "root_agent.yaml",
    ),
)
