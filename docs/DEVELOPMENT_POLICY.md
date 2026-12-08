# AevDB Development and Maintenance Policy

## Purpose

AevDB accepts real-world feedback from people who choose to use the project. The project does not require the maintainer to perform routine manual testing on a personal device before every change or release. Users may report defects or request improvements when they encounter a problem or have a use case to propose.

This policy does not mean that unverified behavior is considered correct, or that safety and data-integrity work can be skipped.

## User feedback

Use GitHub Issues in the AevDB repository:

- **Bug report:** Describe the observed behavior, expected behavior, reproduction steps, environment, and relevant error output.
- **Feature request:** Explain the use case, the desired behavior, and why the capability would be useful.
- **Documentation issue:** Identify the unclear or incorrect passage and suggest what needs clarification.

Do not include passwords, access tokens, private database contents, or other sensitive information in an issue. For a suspected security vulnerability, follow [SECURITY.md](../SECURITY.md) instead of posting exploit details publicly.

## Triage and response

Reports are reviewed and prioritized according to severity, reproducibility, data-integrity impact, compatibility, and available implementation capacity. A report is not a guarantee that a change will be accepted or delivered by a particular date.

When practical, maintainers will:

1. Confirm and classify the report.
2. Request only the additional information needed to understand it.
3. Reproduce or isolate the issue where feasible.
4. Implement and review a fix or explain why it will not be addressed.
5. Record relevant changes and known limitations in the documentation or changelog.

## Verification and release transparency

- Automated checks in GitHub Actions are the primary routine verification mechanism.
- Manual testing by the project maintainer is not a release prerequisite.
- Tests and checks that have not been run must not be described as passed.
- A CI pass does not prove behavior on every operating system, device, filesystem, storage device, or deployment configuration.
- High-risk areas—especially persistence, recovery, concurrency, and distributed consensus—must retain explicit limitations until the relevant failure scenarios have been verified.
- Known unverified areas and outstanding risks should be documented in the roadmap, release notes, or issue tracker.
- Users should keep independent backups and should not rely on early-stage AevDB for irreplaceable or production-critical data.

## Scope

This policy describes the project's feedback and maintenance approach. It does not promise support response times, backward compatibility, production readiness, or that every request will be implemented.
