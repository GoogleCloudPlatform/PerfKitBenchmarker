---
title: PKB Website Development
layout: page
---

# PKB Website Development

The PKB website uses [GitHub Pages](https://docs.github.com/en/pages) for
hosting and [GitHub Actions](https://github.com/features/actions) for build and
deploy. This uses source code in the `docs` folder to automatically deploy the
website (hosted in the `gh-pages` branch) upon each commit. See the
[config](https://github.com/GoogleCloudPlatform/PerfKitBenchmarker/blob/master/.github/workflows/mkdocs-gh-pages.yml)
for the config.

## Setup and Running MkDocs

Clone PKB and then install prerequisites with the following command:

```bash
pip install -r requirements-docs.txt
```

From `~/PerfKitBenchmarker` (or your local repo root), run `mkdocs`:

```bash
mkdocs serve --livereload -w .
```
