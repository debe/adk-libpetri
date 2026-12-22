# spec/

Cross-language specification of adk-libpetri: the contract every language
port (Java, Python, and later ports) implements, stated once, language-neutral.

- [`00-index.md`](00-index.md): the chapters and the requirement-ID scheme.
- `fixtures/nets/*.json`: the canonical structure of every stock subnet.
  Java's `SpecFixturesTest` writes them (`-Dspec.fixtures.write=true`) and
  golden-checks them; Python's `tests/conformance` golden-checks the same
  files, so a topology drift in either port fails that port's build.
- `fixtures/blueprints/*.json`: the net, its turn-by-turn form and the claim
  verdicts of a YAML blueprint both ports have, each in its own file with its own code names.
  Java's `SpecFixturesTest` writes them; Python's
  `tests/conformance/test_blueprint_fixtures.py` checks its file against them.
- `fixtures/turn-models/*.txt`: each Java workflow topology-probe shape's
  run net and the turn models Java derives from it (ADR 0014 decision 6).
  The same `SpecFixturesTest` run writes and golden-checks them (and
  removes files for retired shapes); Python's
  `tests/workflow/test_turn_model_fixtures.py` derives the models again
  from each file's run net and compares them arc for arc, including the
  projection of queues an unbudgeted fork can grow. Regenerate both
  sets with `cd java && ./mvnw test -Dtest=SpecFixturesTest -Dspec.fixtures.write=true`.
- [`coverage-matrix.md`](coverage-matrix.md): requirement -> Java test -> Python test.
- `api/python.txt`: the Python port's public API (every name in a public
  package's `__all__`, with signatures and `@experimental` flags), written
  and golden-checked by `python/tests/test_public_api.py`
  (`PUBLICAPI_WRITE=1` regenerates it), so an API change shows up as a diff.

A behaviour that only one port has (request-input resume in compiled
workflows, for example) is still specified here with its port named.
