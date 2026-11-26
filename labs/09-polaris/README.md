# Lab 09 — Polaris

## Validations

- Polaris and PostgreSQL deployed with Helm; health check UP.
- Existing Iceberg orders registered without copying data; users created through Polaris: 54 users and 2833 orders.
- Dev schema evolution validated; orders count unchanged.
- Analyst reads 2833 orders; INSERT and ALTER rejected with Forbidden (expected).
- Isolated principal silver_only -> silver_only_role -> silver_reader: Silver read succeeds (2833 orders); Gold read is forbidden. Dev read of the same Gold test table succeeds.
- Cleanup removes test users and Gold objects without PURGE; Silver orders remains registered for Trino.

## Answers

1. SHOW NAMESPACES in lab uses HadoopCatalog and S3 metadata; in polaris it calls the REST catalog. The catalog prefix selects the implementation. Polaris client credentials authenticate REST/OAuth requests; S3 credentials separately authorize file access.
2. register_table adds a catalog pointer to an existing metadata JSON. It does not copy Parquet files or rewrite Iceberg metadata. Continuing writes via the independent Hadoop catalog risks divergent metadata pointers and lost updates.
3. New users files are written to the catalog-configured warehouse in the same S3 bucket. Registration reuses existing files; CREATE TABLE and INSERT produce new metadata and data files.
4. Schema changes create a new metadata JSON and advance the Polaris pointer. They do not rewrite existing Parquet files. ALTER requires TABLE_WRITE_PROPERTIES; reader privileges are insufficient. DROP then ADD country creates a new field identity and does not restore old values.
5. INSERT needs TABLE_WRITE_DATA. catalog_reader provides listing and metadata/data read privileges, not write privileges. A rejected catalog commit cannot publish a new table snapshot; uncommitted files can remain after a failed write.
6. silver_reader grants NAMESPACE_LIST, TABLE_LIST, NAMESPACE_READ_PROPERTIES, TABLE_READ_PROPERTIES and TABLE_READ_DATA only on silver. The isolated principal has no catalog-wide reader role. Direct S3 access remains separately controlled and is not protected by Polaris RBAC alone.
7. Git contains deployment templates, Python exercises, validation evidence and Iceberg metadata/manifests. Data files and credentials are excluded.

## Run

Run from the repository root with uv run python labs/09-polaris/<script>.py.
Set LAB_BUCKET_NAME, POLARIS_URI, POLARIS_CATALOG, AWS_REGION and refreshed S3 environment credentials. Supply POLARIS_DEV_CREDENTIAL, POLARIS_ANALYST_CREDENTIAL and POLARIS_SILVER_CREDENTIAL from private files outside Git.

session.py configures Spark 4.0 / Scala 2.13 with Iceberg 1.11.0. setup_silver_role.py is a one-time management script requiring a root TOKEN environment variable; it saves the generated credential outside Git with mode 600. Do not rerun principal creation on an existing deployment.

Run lab_polaris.py, check_schema.py, check_analyst.py, check_silver_reader.py, then cleanup.py. After cleanup users and Gold must be recreated before repeating their exercises. The registered orders table is retained for the next lab.

## Issues and fixes

- Onyxia namespace quotas: reduced IDE resource limits so Polaris and PostgreSQL fit.
- AWS default profile absent after restart: refreshed the Onyxia AWS CLI configuration and exported temporary credentials.
- Used the Iceberg connector matching installed Spark 4.0 rather than a different Spark version.
- Forbidden errors in negative permission tests are expected successes, not infrastructure failures.
