# Security Policy

## Supported Versions

| Version | Supported          |
|---------|--------------------|
| latest  | :white_check_mark: |

## Reporting a Vulnerability

**Please do not open a public GitHub issue for security vulnerabilities.**

If you discover a security vulnerability in Library Management Backend, please report it responsibly:

1. **Report privately**: open a [GitHub Security Advisory](../../security/advisories/new) on this repository.
2. **Include**:
   - Description of the vulnerability
   - Steps to reproduce
   - Potential impact
   - Suggested fix (if any)

You should receive an acknowledgment within **48 hours**. We will work with you to understand the issue and coordinate a fix before any public disclosure.

## Scope

The following are in scope:

- Authentication and authorization flaws (JWT handling, bcrypt password storage)
- Injection vulnerabilities (SQL injection, XSS, command injection)
- Sensitive data exposure (credentials, tokens, PII leaks)
- Broken access control (unauthenticated access to `POST`/`PUT`/`DELETE` endpoints)
- Request validation bypass (mass assignment via DTOs, struct-tag validation gaps)
- Dependency vulnerabilities with a known exploit

The following are **out of scope**:

- Issues in third-party services or hosting providers
- Denial of service via rate limiting
- Self-hosted deployment misconfigurations (e.g., using demo credentials in production)

## Disclosure Policy

- We follow [coordinated disclosure](https://en.wikipedia.org/wiki/Coordinated_vulnerability_disclosure).
- We aim to release a fix within **14 days** of confirming a vulnerability.
- Credit will be given to reporters in the release notes unless they prefer to remain anonymous.
