# Testing the API with Postman or Bruno

Both collections cover the full REST surface — health/readiness, auth, authors/books/borrowers/loans CRUD, borrow/return, loan history lookups — plus the error paths worth knowing about: wrong credentials, a write attempted without a token, 404s with specific messages, and the `409`s the schema's `ON DELETE RESTRICT` foreign keys produce (you can't delete an author with books, a book or borrower with loan history, or return the same loan twice). They're generated from the same request set, so picking one tool over the other doesn't mean missing coverage.

| | Postman | Bruno |
|---|---|---|
| Files | `postman/Library-Management-Backend.postman_collection.json` + `postman/Library-Management-Backend.postman_environment.json` | `bruno/` (one `.bru` file per request, folders mirror Postman's) |
| Storage | JSON blob | Plain text, git-diff-friendly |
| Requires an account? | No (Postman app itself doesn't require sign-in to run a local collection) | No — Bruno is fully offline, no cloud sync at all |

## Postman

1. Open Postman → **Import** → select both `postman/Library-Management-Backend.postman_collection.json` and `postman/Library-Management-Backend.postman_environment.json`.
2. Select the **Library Management Backend - Local** environment. Defaults to `baseUrl = http://localhost:8080`.
3. Run **Auth → Login (admin)** first — its test script captures the JWT into the `token` environment variable, which every other request's Authorization header (`Bearer {{token}}`, set at the collection level) then uses automatically. Every `GET` in this API is intentionally public and doesn't need it.
4. Run requests individually, or use **Collection Runner** to run the whole collection top to bottom — it walks through a full, realistic lifecycle: create an author → create a book (3 copies) → create a borrower → borrow two copies → confirm `availableCopies` drops → return both → confirm the double-return and referenced-entity deletes all correctly `409` → clean up a disposable, never-referenced author to show a normal delete succeeding. All 49 assertions across all 33 requests pass end to end against a real local server.

Command line, via [newman](https://github.com/postmanlabs/newman):

```bash
npx newman run postman/Library-Management-Backend.postman_collection.json \
  -e postman/Library-Management-Backend.postman_environment.json
```

## Bruno

[Bruno](https://www.usebruno.com/) stores each request as a plain-text `.bru` file instead of one large JSON blob — diffs in PRs show exactly which request changed, and nothing is stored in the cloud.

1. Open Bruno → **Open Collection** → select the `bruno/` folder.
2. Select the **Local** environment (matches Postman's defaults: `baseUrl = http://localhost:8080`).
3. Same flow as Postman: run **Auth → Login (admin)** first, then anything else — the collection-level `auth { mode: bearer }` (in `collection.bru`) means every request sends `Authorization: Bearer {{token}}` unless it explicitly sets `auth { mode: none }` (the public `GET`s, health checks, login itself).

Command line, via the [Bruno CLI](https://docs.usebruno.com/bru-cli/overview):

```bash
npx @usebruno/cli run bruno --env Local
```

## Example requests (both tools send the same thing)

**Login:**

```
POST {{baseUrl}}/api/v1/auth/login
Content-Type: application/json

{"username": "admin", "password": "admin123"}
```

**Create a book (needs the token from Login, and an existing author's ID):**

```
POST {{baseUrl}}/api/v1/books
Authorization: Bearer {{token}}
Content-Type: application/json

{"isbn": "9780441013593", "title": "Dune", "authorId": 1, "totalCopies": 3}
```

**Borrow a copy:**

```
POST {{baseUrl}}/api/v1/loans
Authorization: Bearer {{token}}
Content-Type: application/json

{"bookId": 1, "borrowerId": 1, "loanPeriodDays": 14}
```

**Specific, not generic, errors** — every failure mode the API returns is deliberately identifiable, not a blanket message:

| Try this | Expect |
|---|---|
| Wrong password | `401` `"invalid username or password"` |
| Create a post/author/book without a token | `401` `"missing bearer token"` |
| `GET` a nonexistent book | `404` `"book not found"` |
| Delete an author with books | `409` `"author has books in the catalog and cannot be deleted"` |
| Return an already-returned loan | `409` |

The **Cleanup** folder in both collections walks through every one of these deliberately, in order, against real data created earlier in the same run.

## Keeping both in sync

The Bruno collection is generated from the Postman collection (same request set, folder structure, and test assertions translated to Bruno's `test()`/`expect()` syntax) rather than hand-maintained separately — if you add or change a request, update the Postman collection and regenerate `bruno/` from it so the two never drift apart.
