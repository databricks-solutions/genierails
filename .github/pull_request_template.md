## What this changes

<!-- One or two sentences: what and why. Link the issue, if there is one. -->

## How it was tested

<!-- The commands you ran and their result, for example:
     pytest shared/tests/test_<area>.py
     pytest shared/tests/
     (cd shared && bash test.sh --skip-tf)
     Add the `run-integration` label if this needs the integration tests. -->

## Checklist

- [ ] Unit tests added or updated for the behaviour change
- [ ] `## [Unreleased]` entry in `CHANGELOG.md` (if users would notice)
- [ ] Docs updated: the REFERENCE.md row for any new or changed `make` target or setting, and the walkthrough or playbook that shows it
- [ ] Works on both AWS and Azure (or the cloud-specific part lives in `aws/` or `azure/`)
- [ ] No credentials, `auth.auto.tfvars`, state or plans committed

See `CONTRIBUTING.md` for how to run the tests.
