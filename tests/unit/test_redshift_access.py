import pytest
import yaml

from cdebite.warehouse.redshift_access import ensure_redshift_access


class FakeDataApi:
    def __init__(self):
        self.statements = []
        self.statement_ids = {}

    def execute_statement(self, **kwargs):
        statement_id = f"statement-{len(self.statements)}"
        self.statements.append(kwargs["Sql"])
        self.statement_ids[statement_id] = kwargs["Sql"]
        return {"Id": statement_id}

    def describe_statement(self, *, Id):
        return {"Status": "FINISHED"}

    def get_statement_result(self, *, Id):
        return {"Records": [[{"longValue": 0}]]}


class FakeRedshiftServerless:
    def get_namespace(self, *, namespaceName):
        assert namespaceName == "cdebite-dev"
        return {
            "namespace": {
                "adminPasswordSecretArn": "arn:aws:secretsmanager:secret",
            }
        }


class FakeSession:
    def __init__(self):
        self.data_api = FakeDataApi()

    def client(self, name, *, region_name):
        assert region_name == "eu-central-1"
        if name == "redshift-data":
            return self.data_api
        if name == "redshift-serverless":
            return FakeRedshiftServerless()
        raise AssertionError(f"Unexpected client: {name}")


def test_redshift_dbt_profile_relies_on_the_bootstrapped_user_role():
    with open("dbt/profiles.yml", encoding="utf-8") as profile_file:
        profile = yaml.safe_load(profile_file)

    redshift = profile["cdebite_local"]["outputs"]["redshift"]

    assert "role" not in redshift


def test_ensure_redshift_access_creates_role_user_and_grants_copy_access():
    session = FakeSession()

    ensure_redshift_access(
        session,
        region="eu-central-1",
        namespace_name="cdebite-dev",
        workgroup_name="cdebite-dev",
        database="cdebite",
        db_role="cdebite_dbt",
        db_user="IAMR:cdebite-dbt-runner-task",
        copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
    )

    statements = session.data_api.statements
    revoke_assumerole = "REVOKE ASSUMEROLE ON ALL FROM PUBLIC FOR ALL"
    grant_assumerole = (
        "GRANT ASSUMEROLE ON 'arn:aws:iam::123456789012:role/redshift-copy' "
        'TO ROLE "cdebite_dbt" FOR COPY'
    )
    assert revoke_assumerole in statements
    assert statements.index(revoke_assumerole) < statements.index(grant_assumerole)
    assert "CREATE ROLE \"cdebite_dbt\"" in statements
    assert (
        'CREATE USER "IAMR:cdebite-dbt-runner-task" PASSWORD DISABLE'
        in statements
    )
    assert grant_assumerole in statements
    assert (
        'GRANT ROLE "cdebite_dbt" TO "IAMR:cdebite-dbt-runner-task"'
        in statements
    )


def test_ensure_redshift_access_rejects_invalid_identifiers():
    with pytest.raises(ValueError, match="Invalid Redshift identifier"):
        ensure_redshift_access(
            FakeSession(),
            region="eu-central-1",
            namespace_name="cdebite-dev",
            workgroup_name="cdebite-dev",
            database="cdebite",
            db_role='dbt"; DROP USER admin; --',
            db_user="IAMR:cdebite-dbt-runner-task",
            copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
        )
