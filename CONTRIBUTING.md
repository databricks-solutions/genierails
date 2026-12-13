# Contributing to GenieRails

Thanks for helping improve GenieRails. This page covers how to run the tests
and what a pull request needs. For what GenieRails is and how to use it, start
at the [README](README.md).

**Security issues:** don't open a public issue. Follow [SECURITY.md](SECURITY.md).

## Set up

You need the local tools in [Prerequisites, Check 2](shared/docs/prerequisites.md#software)
(Python 3.10+, Terraform >= 1.7, GNU Make, Git). CI uses Python 3.11 and
Terraform 1.11. Then install the test dependencies, as CI does:

```bash
python3 -m pip install -r shared/requirements-dev.txt
```

The unit tests need no Databricks, model or Terraform credentials.

## Run the tests

From the repository root:

```bash
pytest shared/tests/                          # the unit suite, as CI runs it (slow: run it before you push)
pytest shared/tests/test_reference_coverage.py   # one file while you iterate
pytest shared/tests/ -k "release_plan"        # tests whose name matches
(cd shared && bash test.sh --skip-tf)         # the E2E validation job: example configs through validate_abac.py
```

`make test-unit` from `aws/` or `azure/` runs the same unit suite. Tests that
drive real `terraform plan` / `terraform test` (mock providers, no credentials)
skip when Terraform isn't installed; CI sets `REQUIRE_TERRAFORM_TESTS=1` so they
can't skip there.

The pytest settings live in the root `pyproject.toml`, so `pytest` also works
from `shared/`. Its `pythonpath` puts `shared/` and `shared/scripts` on
`sys.path`, the two import roots: import `scripts.<name>` or a top-level
`shared/` module by name, and don't add `sys.path` inserts to tests. Scripts run
by path (`python3 shared/scripts/x.py`) get the same roots from
`shared/scripts/_shared_path.py`; nothing needs to be pip-installed.

Integration tests provision real workspaces and need account-admin
credentials; on a pull request they run only with the `run-integration` label.
See [Integration Testing](shared/docs/integration-testing.md).

## Pull requests

Open pull requests against `main`. CI runs the **Unit Tests** and **E2E
Validation** jobs on every one, and both must pass. Fill in the
[pull request template](.github/pull_request_template.md). In particular:

- **Tests.** Add or update unit tests for any behaviour change. Many docs are
  tested too: for example, [REFERENCE.md](REFERENCE.md) must have a row for
  every `make` target and setting (`shared/tests/test_reference_coverage.py`),
  and every link in the root README must resolve.
- **Changelog.** Add a line under `## [Unreleased]` in
  [CHANGELOG.md](CHANGELOG.md) for anything a user would notice. AWS and Azure
  share the one changelog; say so when an entry applies to only one cloud.
- **Docs.** Update the docs a change affects: the command or setting row in
  REFERENCE.md, and the walkthrough or playbook that shows it.
- **No credentials.** Never commit `auth.auto.tfvars`, secrets, Terraform state
  or plans. Use placeholders in examples.
- **Both clouds.** Code in `shared/` runs on AWS and Azure; keep cloud-specific
  behaviour in `aws/` or `azure/`.

## Releases

The product version is in [`shared/VERSION`](shared/VERSION); the SDK user
agent reads it. A release bumps `shared/VERSION`, moves the `Unreleased`
entries under a new `## [x.y.z] - <date>` heading in CHANGELOG.md, and tags
`vx.y.z` on GitHub. `shared/tests/test_product_version.py` checks the two
agree.

## License

See [LICENSE.md](LICENSE.md).
