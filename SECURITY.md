# Security Policy

## Supported Versions

DKVS is a learning-oriented portfolio project. Only the latest commit on `main` is actively maintained.

| Version | Supported |
|---------|-----------|
| Latest `main` | ✅ |
| Tagged releases | Bug fixes only |

## Reporting a Vulnerability

**Please do not open a public GitHub issue for security vulnerabilities.**

To report a security issue, email the maintainer directly. You can find contact information on the GitHub profile associated with this repository.

Please include:
- A description of the vulnerability
- Steps to reproduce
- Potential impact
- A suggested fix if you have one

You can expect an acknowledgement within 72 hours and a resolution or status update within 14 days.

## Scope

Security reports are accepted for:
- Authentication bypass (`DKVS_API_KEY`)
- Data corruption or loss in the storage engine or WAL
- Raft safety invariant violations (electing two leaders in the same term, committing uncommitted entries)
- Network-accessible vulnerabilities in the HTTP server

Out of scope:
- Denial of service from legitimate cluster traffic
- Issues requiring local filesystem access as a prerequisite
