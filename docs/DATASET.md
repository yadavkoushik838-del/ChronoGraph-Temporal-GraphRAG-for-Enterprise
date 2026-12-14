# Sample Enterprise Forensics Dataset

ChronoGraph includes a multi-source synthetic engineering history spanning **January 2023 – March 2024** with **26 records** across Slack, GitHub, and Jira.

## Dataset Files

1. `data/sample_records.json` (20 unified records, preserving original IDs `slack-001` through `github-pr-031` plus extended operational milestones):
   - **Q1 2023**: Alice flags rising AWS infrastructure & NAT Gateway costs (`slack-001`); Bob proposes evaluating GCP (`slack-002`); Priya argues against rushing migration before IAM/SOC2 controls (`slack-003`).
   - **Q2 2023**: Marcus logs AWS `us-east-1` NAT/EKS throttling (`jira-188`); Chen opens AWS vs GCP proof-of-concept PR (`github-pr-014`) and Terraform/Kubernetes benchmark commits (`github-commit-9a41f`); Maya documents formal evaluation criteria (`jira-203`); Priya verifies GCP Workload Identity & KMS (`slack-006`).
   - **Q3 2023**: Benchmark confirms 34% projected cost reduction (`jira-245`); Maya recommends staged migration (`slack-009`); Architecture Review Board approves Decision `DEC-2023-08` (`jira-270`); Chen merges migration preparation PR (`github-pr-031`).
   - **Q4 2023 – Q1 2024**: Elena implements Cloud SQL PostgreSQL replication (`github-pr-048`), staging GKE load test succeeds (`slack-014`), post-cutover PgBouncer pool incident (`jira-312`) and immediate remediation commit (`github-commit-c71b2`), 68% AWS spend reduction confirmed (`slack-019`), SOC2 Type II audit passes (`jira-360`), ChronoGraph integration (`github-pr-079`), and legacy EKS decommissioning (`slack-025`).

2. Native Source Format Samples (`data/samples/`):
   - `data/samples/slack_messages.json`: Native Slack fields (`channel`, `thread_ts`, `user`).
   - `data/samples/github_records.json`: Native GitHub commits (`sha`, `message`) and pull requests (`pr_number`, `title`, `body`).
   - `data/samples/jira_issues.json`: Native Jira issue schema (`issue_key`, `summary`, `description`, `comments`).
