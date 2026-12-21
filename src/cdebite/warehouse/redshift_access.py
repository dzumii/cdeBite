from __future__ import annotations

import re
import time
from typing import Any


IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
IAM_USER_PATTERN = re.compile(r"^IAMR:[A-Za-z0-9+=,.@_-]+$")
ROLE_ARN_PATTERN = re.compile(r"^arn:aws:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+$")


def _quote_identifier(identifier: str, *, pattern: re.Pattern[str]) -> str:
    if not pattern.fullmatch(identifier):
        raise ValueError(f"Invalid Redshift identifier: {identifier}")
    return f'"{identifier}"'


def _wait_for_statement(
    client: Any,
    statement_id: str,
    *,
    timeout_seconds: int,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while True:
        result = client.describe_statement(Id=statement_id)
        status = result["Status"]
        if status == "FINISHED":
            return
        if status in {"FAILED", "ABORTED"}:
            raise RuntimeError(
                f"Redshift Data API statement {statement_id} {status.lower()}: "
                f"{result.get('Error', 'No error detail returned')}"
            )
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Redshift Data API statement {statement_id} did not finish "
                f"within {timeout_seconds} seconds"
            )
        time.sleep(1)


def _execute_statement(
    client: Any,
    *,
    database: str,
    secret_arn: str,
    workgroup_name: str,
    sql: str,
    timeout_seconds: int,
) -> str:
    response = client.execute_statement(
        Database=database,
        SecretArn=secret_arn,
        WorkgroupName=workgroup_name,
        Sql=sql,
    )
    statement_id = response["Id"]
    _wait_for_statement(
        client,
        statement_id,
        timeout_seconds=timeout_seconds,
    )
    return statement_id


def _query_count(client: Any, *, statement_id: str) -> int:
    result = client.get_statement_result(Id=statement_id)
    value = result["Records"][0][0]
    for key in ("longValue", "stringValue"):
        if key in value:
            return int(value[key])
    raise ValueError("Redshift Data API count query returned no numeric value")


def ensure_redshift_access(
    session: Any,
    *,
    region: str,
    namespace_name: str,
    workgroup_name: str,
    database: str,
    db_role: str,
    db_user: str,
    copy_role_arn: str,
    timeout_seconds: int = 300,
) -> None:
    role_identifier = _quote_identifier(db_role, pattern=IDENTIFIER_PATTERN)
    user_identifier = _quote_identifier(db_user, pattern=IAM_USER_PATTERN)
    if not ROLE_ARN_PATTERN.fullmatch(copy_role_arn):
        raise ValueError("Invalid Redshift COPY IAM role ARN")
    if not IDENTIFIER_PATTERN.fullmatch(database):
        raise ValueError("Invalid Redshift database name")

    serverless = session.client("redshift-serverless", region_name=region)
    data_api = session.client("redshift-data", region_name=region)
    namespace = serverless.get_namespace(namespaceName=namespace_name)["namespace"]
    secret_arn = namespace["adminPasswordSecretArn"]

    role_check = _execute_statement(
        data_api,
        database=database,
        secret_arn=secret_arn,
        workgroup_name=workgroup_name,
        sql=(
            "SELECT COUNT(*) FROM svv_roles "
            f"WHERE role_name = '{db_role}'"
        ),
        timeout_seconds=timeout_seconds,
    )
    if _query_count(data_api, statement_id=role_check) == 0:
        _execute_statement(
            data_api,
            database=database,
            secret_arn=secret_arn,
            workgroup_name=workgroup_name,
            sql=f"CREATE ROLE {role_identifier}",
            timeout_seconds=timeout_seconds,
        )

    user_check = _execute_statement(
        data_api,
        database=database,
        secret_arn=secret_arn,
        workgroup_name=workgroup_name,
        sql=f"SELECT COUNT(*) FROM pg_user WHERE usename = '{db_user}'",
        timeout_seconds=timeout_seconds,
    )
    if _query_count(data_api, statement_id=user_check) == 0:
        _execute_statement(
            data_api,
            database=database,
            secret_arn=secret_arn,
            workgroup_name=workgroup_name,
            sql=f"CREATE USER {user_identifier} PASSWORD DISABLE",
            timeout_seconds=timeout_seconds,
        )

    statements = (
        "REVOKE ASSUMEROLE ON ALL FROM PUBLIC FOR ALL",
        "CREATE SCHEMA IF NOT EXISTS raw_stage",
        "CREATE SCHEMA IF NOT EXISTS analytics",
        f"GRANT CREATE ON DATABASE {database} TO ROLE {role_identifier}",
        f"GRANT USAGE, CREATE ON SCHEMA raw_stage TO ROLE {role_identifier}",
        f"GRANT USAGE, CREATE ON SCHEMA analytics TO ROLE {role_identifier}",
        (
            "GRANT SELECT, INSERT, DELETE ON ALL TABLES IN SCHEMA raw_stage "
            f"TO ROLE {role_identifier}"
        ),
        (
            f"GRANT ASSUMEROLE ON '{copy_role_arn}' "
            f"TO ROLE {role_identifier} FOR COPY"
        ),
        f"GRANT ROLE {role_identifier} TO {user_identifier}",
    )
    for sql in statements:
        _execute_statement(
            data_api,
            database=database,
            secret_arn=secret_arn,
            workgroup_name=workgroup_name,
            sql=sql,
            timeout_seconds=timeout_seconds,
        )
