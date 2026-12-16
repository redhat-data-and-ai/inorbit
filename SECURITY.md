# Security policy

## Reporting a vulnerability

Please don't report security issues in public issues or pull requests.

Use GitHub's private reporting instead: go to the **Security** tab of this repository and click **Report a vulnerability**. Include what you found, how to reproduce it, and the InOrbit commit you tested.

We aim to acknowledge reports within 5 business days and to agree a fix and disclosure timeline with you.

## Supported versions

Security fixes go to the latest release and to `main`.

## Handling credentials

InOrbit reads Airflow, Fivetran, Snowflake, and Slack credentials from environment variables or a gitignored `.env`. Never put real credentials in `configs/*.json` files that are committed, in issues, or in logs you share.
