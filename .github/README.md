## CI workflow

GitHub blocked the initial push of the workflow file because the OAuth
token lacked the `workflow` scope. The CI definition is here:

  `.github/ci.yml.pending`

To enable it:

  git mv .github/ci.yml.pending .github/workflows/ci.yml

Then push from a CLI that has `workflow` scope (or add it directly via
GitHub's Actions tab in the web UI). The workflow runs ruff lint, bundle
validate, and pytest on every PR.

