# Contributing to Library Management Backend

Thanks for taking the time to contribute. Please read this guide before opening a PR or issue.

---

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Workflow](#development-workflow)
- [Branching and Commits](#branching-and-commits)
- [Pull Requests](#pull-requests)
- [Testing](#testing)
- [Reporting Bugs](#reporting-bugs)
- [Requesting Features](#requesting-features)

---

## Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](CODE_OF_CONDUCT.md). By participating, you agree to uphold it.

---

## Getting Started

### Prerequisites

- Go 1.25+
- Docker + Docker Compose (optional, for the containerized workflow)
- `make`

### Setup

**Option A — Docker Compose:**

```bash
git clone https://github.com/hoangsonww/Library-Management-Backend.git
cd Library-Management-Backend
make docker-up   # or: docker compose up -d
```

**Option B — Native:**

```bash
go run ./cmd/api
```

The API is now at `http://localhost:8080`.

---

## Development Workflow

The repo is a single Go binary (`cmd/api`) with a clean layered architecture:

| Layer | Path | Description |
|---|---|---|
| HTTP handlers | `internal/handler` | Request parsing, DTO validation, response envelopes |
| Business logic | `internal/service` | Domain rules (borrow/return transactions, delete-restrictions) |
| Data access | `internal/repository` (or equivalent) | Plain `database/sql` against SQLite |
| CLI / REPL | `internal/cli` | Cobra-based one-shot CLI and interactive REPL, both REST clients of the same API |

**Adding a new endpoint:**
1. Add a request/response DTO with `validate` struct tags.
2. Add the handler and register the route.
3. Add the service method with the actual business rule.
4. Add the corresponding CLI subcommand if it's a common operation.

---

## Branching and Commits

- Branch off `main`. Use a short, descriptive branch name:
  - `feat/loan-renewal`
  - `fix/borrower-email-uniqueness`
  - `docs/architecture-diagram`
  - `chore/upgrade-validator`

- Commit messages should be concise and use the imperative mood:
  - `add loan renewal endpoint`
  - `fix borrower email uniqueness check`
  - `update architecture diagram for borrow/return flow`

- Do not commit directly to `main`.

---

## Pull Requests

- Fill out the PR template completely.
- Keep PRs focused — one logical change per PR.
- All PRs require passing CI (lint, vet, tests, build, Docker image build, security scan).
- Add screenshots for any CLI/REPL output changes.
- Request review from a maintainer when ready.

**Before submitting:**

```bash
golangci-lint run ./...
go vet ./...
go build ./...
go test -race ./...
```

---

## Testing

```bash
go test -v -race -coverprofile=coverage.txt -covermode=atomic ./...
```

**Rules:**
- Write tests for every function added or modified.
- Delete-restriction and transactional borrow/return behavior should be tested against a real SQLite instance, not mocked.
- All tests must pass before a PR can be merged.

For manual verification, use the bundled [Postman/Bruno collections](../POSTMAN_BRUNO.md).

---

## Reporting Bugs

Use the [Bug Report](.github/ISSUE_TEMPLATE/bug_report.yml) issue template. Include:

- Steps to reproduce
- Expected vs. actual behavior
- Which area is affected (authors, books, borrowers, loans, auth, CLI/REPL)
- Relevant logs or screenshots

---

## Requesting Features

Use the [Feature Request](.github/ISSUE_TEMPLATE/feature_request.yml) issue template. Explain the problem you're solving, not just the solution you want.
