# Changelog

Each release's section here becomes its notes on [GitHub](https://github.com/redivis/redivis-python/releases);
see [CONTRIBUTING.md](CONTRIBUTING.md#to-upload-to-pypi). Notes for releases before this file was added are on GitHub.

## Unreleased

## 0.23.0

### Features

- A new `usage_rule_overrides` setting, e.g. `redivis.config(usage_rule_overrides=["api"])` (or the
  `REDIVIS_USAGE_RULE_OVERRIDES` environment variable, e.g. `api,exports`), lets an administrator of an organization
  override the usage rules it sets on its datasets: `"exports"` for its export restrictions, `"api"` for access through
  the API, and `"agents"` for access by AI agents. Administrators are held to these rules unless they ask to override
  them.

## 0.22.4

### Fixes

- `Dataset.create()` no longer sends a `null` description when none is given.

## 0.22.3

### Improvements

- Internal changes to the requests that the client makes to the Redivis API.

## 0.22.2

### Fixes

- A cached login that can no longer be refreshed (e.g. it was revoked, or has expired) no longer prompts a login before
  a request is even sent. Requests are made anonymously instead, so public data can still be read, and you're only
  prompted to log in when the API requires it. Similarly, a cached token is sent as is, rather than prompting for more
  scope until the API asks for it.
- When the API requires you to sign in with a particular login (e.g. through your organization's identity provider),
  the sign-in page asks you to use that login again. It now needs your current token to look the login up, which is
  sent along with the login request; older versions of the client are shown the usual sign-in options instead.

## 0.22.1

### Fixes

- `version.tag` is now always the version's tag as the API returns it, e.g. `v1.0`, rather than sometimes the form used
  in references (`v1_0`), e.g. for `dataset.version()` on a dataset referenced as `owner.dataset:v1_0`. Either form is
  still accepted wherever a tag is passed.
- `redivis.dataset(..., version="v1.0")`, and the datasets returned by `version.dataset()` and
  `dataset.previous_version()`, now write the version as `v1_0` in their references, as elsewhere.

## 0.22.0

****This release adds `redivis.config()` for library-wide settings, keeps each environment's login separate, and
fixes many bugs in uploads, downloads, and authentication****

### What's new

- New `redivis.config()` sets library-wide defaults, and returns the current configuration. Each setting falls back to
  its `REDIVIS_*` environment variable (e.g., `REDIVIS_DEFAULT_WORKFLOW`) when it isn't set.
  ```python
  redivis.config(default_workflow="username.workflow_name", progress=False)
  table = redivis.table("my_table")  # A table in username.workflow_name
  ```
  The settings are `default_workflow`, `default_dataset`, `default_user`, `default_organization`, `api_endpoint`,
  `config_dir`, `tmp_dir`, `max_parallelization`, and `progress`. Settings are now read when they're used, rather than
  when `redivis` is imported, so changing an environment variable after importing the package takes effect.
- Credentials are cached separately for each environment, so logging in to another one (via `api_endpoint`) no longer
  replaces your redivis.com login. Those for redivis.com stay in `~/.redivis/python_credentials`, shared with earlier
  versions of the client.
- The directory where credentials are cached can be changed with `config_dir` (or `REDIVIS_CONFIG_DIR`), e.g., where
  the home directory isn't writable.

### Improvements and fixes

Authentication

- A temporary server error while refreshing your login no longer logs you out; you're only asked to log in again if
  the login was revoked or has expired.
- Cached credentials are written in a single step, and are only readable by you, so another process using the client
  at the same time (e.g., a second notebook kernel) never reads a partially written file.

Uploads

- Fixed `table.add_files()` failing when given bytes, and uploads of bytes now show a progress bar.
- `upload.create()` checks for an upload with the same name before uploading the data, rather than after, and cleans
  up the files it creates. `remove_on_fail=True` now works without `raise_on_fail=True`.
- Interrupted uploads retry correctly: resumable uploads restart when their session has expired, and other uploads
  resend their data from the start.
- Temporary uploads no longer send your Redivis credentials to the storage service, or ask you to log in.
- `upload.get()` returns the upload, and `upload.list_variables()` lists every variable by default.
- Uploading a pandas DataFrame or Arrow table no longer imports polars, dask, and geopandas.
- Fixed uploading a dask DataFrame with recent versions of dask, which failed for any DataFrame with a column of
  Python objects (e.g., strings or dates).

Downloads

- Downloads are written to a temporary file, which replaces the destination only once it's complete and its MD5 hash
  has been verified, so an interrupted download never leaves a partial file in its place.
- A download that can't be resumed starts over, rather than failing, and downloads no longer require the server to
  report their size.
- Parallel downloads log in again (once) when their credentials are rejected.
- `file.read()` handles `end_byte=0`, and `file.stream()` returns bytes again.

Reading tables and queries

- Fixed `to_polars_lazyframe()` with polars 2, which removed an argument the client passed to it.
- Tables whose size isn't known yet can be read.
- Read streams raise an error when given `variables` or `max_results`, rather than ignoring them.
- Variables, including geography variables, are matched case-insensitively when reading.
- Requests that only read data are retried after connection failures and timeouts.
- Reading a query's results is faster for queries that finish quickly: the API returns their rows in the same response
  that runs the query, rather than the client waiting for the query and then reading its rows separately. Reads of
  large results, and other uses of a query (e.g., `query.get()` or `query.download()`), are unchanged.
- A query used from several threads at once is run only once.

Datasets, workflows, and other resources

- References with a dotted version tag, like `"owner.dataset:v1.0"`, are parsed correctly.
- `REDIVIS_DEFAULT_WORKFLOW` and `REDIVIS_DEFAULT_DATASET` may be owned by an organization, and are validated.
- Fixed `version.dataset()`, `dataset.version()` after `dataset.get()`, and `previous_version()` / `next_version()`
  for the first and last versions.
- `redivis.workflow(name, organization=...)` uses the organization, and names with special characters work in member,
  variable, secret, and parameter references.
- `datasource.update()` works for a datasource without a source dataset, keeps its existing sample, and only updates
  what it's given.
- `transform.run()` and `notebook.run()` wait for the run they started, and raise an error if it's cancelled.
- A transform created without a name is given one, rather than being named "None".
- `version.delete()`, `version.undelete()`, and `transform.cancel()` return the object they were called on.
- Removed a duplicate `DataSource.py` module, which collided with `Datasource.py` on case-insensitive filesystems
  (e.g., macOS and Windows).

Installation

- Requires Python 3.9 or later. On earlier versions, pip installs the previous release.
- No longer installs folium and mapclassify, which geopandas only uses for `GeoDataFrame.explore()`. This makes
  installing the client about 135MB smaller; install them yourself to use `explore()`.
- No longer depends on requests.
