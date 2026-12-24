# Changelog

All notable changes to pystardog are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Support for version 2 of the Stardog Cloud API.** `Client` and `AsyncClient`
  have a new `api_v2()` method that takes a user API token, or on Launchpad an
  access token from your identity provider. It offers `ask`, `generate_query` and
  `stream_ask`, plus `whoami` and `connections`, each with an `async_` version
  (VET-8089).

  A Voicebox app used to hold the connection, database, model, named graphs and
  reasoning setting on the server. On v2 the caller sends them, as a
  `VoiceboxTarget`:

  ```python
  from stardog.cloud import Client, VoiceboxTarget

  with Client() as client:
      target = VoiceboxTarget(connection_id="...", database="sales")
      api = client.api_v2(token="...", target=target)
      answer = api.ask("Who are our top customers?")
  ```

  A target passed to a single call replaces the one given to `api_v2()` whole.
  Launchpad needs v4.3.0 or later.

  Answers have a `success` field, which is `False` if Voicebox failed and
  `content` holds an error message. `message_type` tells an answer from, for
  example, `not_found`, and `followup_examples` holds replies to suggest when
  Voicebox asks for clarification. Unlike on v1, `client_id` does not keep the
  conversations of your users apart: they belong to the account of the token.

- **More detail on Stardog Cloud errors.** `StardogCloudException` has new `code`,
  `details` and `retry_after` attributes, filled in from v2 errors. A 503 now
  raises the new `ServiceUnavailableException`, a subclass of the
  `StardogCloudException` it raised before (VET-8089).

### Deprecated

- **Voicebox app keys.** `Client.voicebox_app()`, `AsyncClient.voicebox_app()`,
  `VoiceboxApp` and `VoiceboxAppSettings` are deprecated. They work as before, but
  creating a `VoiceboxApp` now shows a `FutureWarning`. Stardog Cloud stops
  accepting app keys on 18 February 2027; use `api_v2()` instead. See the
  [migration guide](https://docs.stardog.com/voicebox/voicebox-v2-migration/)
  (VET-8089).

### Fixed

- **`stardog.cloud` can be imported on Python 3.9.** Two method signatures
  used the `str | None` syntax, which needs Python 3.10 (VET-8089).

- **Some Stardog Cloud errors no longer end in an `AttributeError`.** An error
  response whose JSON was not an object now raises a `StardogCloudException` like
  any other error. So does an error page that is not UTF-8, which ended in a
  `UnicodeDecodeError` (VET-8089).

- **Streaming an answer with an unusual line break no longer fails.** A character
  such as U+2028 in the answer ended `stream_ask` in a `JSONDecodeError` (VET-8089).

## [0.22.0] - 2026-11-09

### Changed

- **Graph URIs are now validated before a request is sent.** Every `Connection`,
  `ICV` and `Admin` method that takes a graph URI now rejects values that are not
  valid IRIs, raising `ValueError` instead of forwarding them to the server. The
  reported case was `graph_uri='<urn:graph>'`, which previously created a graph
  whose name contained the angle brackets (PLAT-8477,
  [#212](https://github.com/stardog-union/pystardog/pull/212)).

  The same check is applied to the `ICV.report` parameters that carry IRIs —
  `graph-uri`, `shapes`, `shacl.shape.graphs` and `nodes`. All four are
  multi-valued on that endpoint, so each accepts either a single string or a
  list of strings, and every element is validated.

  This is a behaviour change in a public API. Values that used to reach the
  server and now raise:

  - anything containing a character the IRIREF grammar forbids — `<`, `>`, `"`,
    `{`, `}`, `|`, `^`, `` ` ``, `\`, or a character in the range
    U+0000-U+0020, which covers ASCII whitespace. Consistent with that grammar,
    DEL and the C1 range are permitted and are not rejected.
  - relative names with no scheme, such as `'my-graph'`
  - the empty string, and a bare scheme with nothing after the colon, such as
    `'urn:'`
  - an iterator, such as a generator, passed to one of the multi-valued
    parameters. Validating one would consume it and send an empty parameter, so
    it is rejected rather than silently dropped; a `list`, `tuple`, `set`,
    `frozenset` or `dict_keys` is still accepted
  - a list passed to the scalar `insert_graph_uri` or `remove_graph_uri`
    parameters. Both are typed `Optional[str]`, so a list was never part of the
    contract; it worked only because the value was forwarded to `requests`
    unchecked. Use `using_graph_uri` or `using_named_graph_uri`, which are typed
    `Optional[List[str]]`, where several graphs are genuinely intended.

  The literal `"default"` is still accepted, in any case, by `Connection.add`,
  `Connection.remove` and `Connection.clear`. Those are the methods whose
  `graph-uri` the server maps to the default graph rather than parsing as an
  IRI, so `conn.add(data, graph_uri="default")` continues to work. Elsewhere —
  `insert_graph_uri`, a virtual graph's `named_graph` — it is a relative name
  for a graph called `default` and is rejected with everything else.

  Graphs already created with an invalid name are unaffected — the guard only
  prevents new ones, and cleaning up existing names is out of scope. Note also
  that this validates the pystardog client only: the same payload is still
  accepted from any other HTTP client, so it does not close the underlying
  server-side gap.

### Fixed

- **User and role names are now percent-encoded in URL paths.** Every path
  that embeds a user or role name — `/admin/users/{name}`,
  `/admin/roles/{name}`, `/admin/users/{name}/roles/{role}` and the
  `/admin/permissions/user|role/{name}` family — now encodes the name with
  `urllib.parse.quote(name, safe="")`. Stardog decodes a literal `+` in a path
  segment as a space, so a user such as `a+b@x.com` was created successfully by
  `Admin.new_user()` but every later `Admin.user()`, `User.delete()`,
  `User.permissions()` and similar call on it returned 404. `User.name` and
  `Role.name` are unchanged and still return the raw, unencoded name
  (VET-7683, [#217](https://github.com/stardog-union/pystardog/pull/217)).

  This is a behaviour change for code that worked around the bug by passing an
  already-encoded name, such as `admin.user("a%2Bb%40x.com")`. The name is now
  encoded again and the request returns 404; pass the plain name instead.
  `User.path` and `Role.path` now hold the encoded path.

- **`User.add_role()` and `User.remove_role()` accept a `Role` object.** Both
  are typed `Union[str, Role]` and their docstrings show
  `user.add_role(admin.role('reader'))`, but `add_role` sent the object into
  the JSON body and `remove_role` concatenated it onto the URL, so each raised
  `TypeError` unless given a plain string
  ([#217](https://github.com/stardog-union/pystardog/pull/217)).

## [0.21.0] - 2026-08-31

### Added

- **Published via PyPI trusted publishing.** This release is built and uploaded
  by GitHub Actions using OIDC, so no long-lived PyPI API token is stored
  anywhere in the project. Releases now ship both a wheel and a source
  distribution, and the uploaded artifacts carry
  [PEP 740](https://peps.python.org/pep-0740/) provenance attestations
  ([#207](https://github.com/stardog-union/pystardog/pull/207)).

- **Process management on `Admin`.** Three new methods for inspecting and
  cancelling server-side processes, backed by the `/admin/processes` endpoints
  ([#198](https://github.com/stardog-union/pystardog/pull/198)):
  - `Admin.process(id)` — information about a single process, as a `ProcessInfo`
  - `Admin.processes()` — information about all running processes
  - `Admin.kill_process(id)` — cancel a running process

  A `ProcessInfo` `TypedDict` is now exported from `stardog.admin`, with the
  fields `type`, `db`, `id`, `user`, `status`, `startTime`, and `endTime`.

- **User-defined query IDs.** All query methods on `Connection` now accept an
  optional `query_id` parameter, passed to the server as the query's `id`. This
  makes a query traceable in the Stardog query log and cancellable through the
  admin API without first having to discover the server-assigned ID
  ([#197](https://github.com/stardog-union/pystardog/pull/197)):
  `select()`, `graph()`, `paths()`, `ask()`, and `update()`.

  ```python
  conn.select("select * where { ?s ?p ?o }", query_id="nightly-audit-001")
  ```

### Fixed

- **`VirtualGraph.update()` now sends `mappings.syntax`.** When updating a
  virtual graph with mappings that carry a syntax (such as `MappingFile` or
  `MappingRaw`), the syntax is now sent alongside the mappings. Previously it
  was omitted, so the server fell back to auto-detection and stored a re-parsed
  form of the mapping that did not round-trip. `new_virtual_graph()` already
  sent this; `update()` now matches it. An explicit `mappings.syntax` in
  `options` still wins (PLAT-9239,
  [#202](https://github.com/stardog-union/pystardog/pull/202)).

- **Mutable default argument in `VirtualGraph.update()`.** The `options`
  parameter defaulted to a shared `{}` instance, which persisted across calls.
  It now defaults to `None` and the caller's dict is copied rather than mutated
  ([#202](https://github.com/stardog-union/pystardog/pull/202)).

- **Incorrect return type annotation on `Admin.namespaces()`.** Annotated as
  `Dict`, but pystardog unwraps the server's JSON object and returns a list. Now
  annotated as `List`
  ([#200](https://github.com/stardog-union/pystardog/pull/200)).

### Changed

- **Modernized type annotations in `stardog/admin.py`.** `typing.Dict` and
  `typing.List` in return annotations were replaced with the builtin `dict` and
  `list` generics. This is an annotation-only change with no runtime effect, and
  the minimum supported Python version remains 3.9
  ([#200](https://github.com/stardog-union/pystardog/pull/200)).

## [0.20.0] - 2026-03-18

Released before this changelog was introduced. See the
[commit history](https://github.com/stardog-union/pystardog/compare/0.19.0...0.20.0).

## [0.19.0] - 2025-08-08

Released before this changelog was introduced. See the
[commit history](https://github.com/stardog-union/pystardog/compare/0.18.1...0.19.0).

[Unreleased]: https://github.com/stardog-union/pystardog/compare/0.22.0...HEAD
[0.22.0]: https://github.com/stardog-union/pystardog/compare/0.21.0...0.22.0
[0.21.0]: https://github.com/stardog-union/pystardog/compare/0.20.0...0.21.0
[0.20.0]: https://github.com/stardog-union/pystardog/compare/0.19.0...0.20.0
[0.19.0]: https://github.com/stardog-union/pystardog/compare/0.18.1...0.19.0
