"""
Tests for the commit path of a transaction that only added data files.

A transaction that removed nothing does not need the diff against the last
pushed metadata: the files it added are the ones the catalog recorded for it.
These tests check that such a commit really does skip the diff, that a
transaction which removed something still runs it, and that the files of every
write shape end up in the metadata either way.
"""

import pytest
from utils_pytest import *

TEST_TABLE_NAMESPACE = "test_iceberg_append_only_commit_nsp"
DIFF_INJECTION_POINT = "commit-data-file-diff"

table_counter = 0


@pytest.fixture
def generate_table_name():
    global table_counter
    table_counter += 1

    return "test_iceberg_append_only_commit_" + str(table_counter)


@pytest.fixture
def create_iceberg_table(pg_conn, s3, with_default_location, generate_table_name):
    table_name = generate_table_name

    run_command(f"CREATE SCHEMA {TEST_TABLE_NAMESPACE}", pg_conn)
    run_command(
        f"""
      CREATE TABLE {TEST_TABLE_NAMESPACE}.{table_name} (id int) USING pg_lake_iceberg;
      ALTER FOREIGN TABLE {TEST_TABLE_NAMESPACE}.{table_name} OPTIONS (ADD autovacuum_enabled 'false');
        """,
        pg_conn,
    )
    pg_conn.commit()

    yield table_name

    pg_conn.rollback()
    run_command(f"DROP SCHEMA {TEST_TABLE_NAMESPACE} CASCADE", pg_conn)
    pg_conn.commit()


def error_on_data_file_diff(pg_conn):
    """Make the commit-time data file diff fail, for this session only."""

    run_command("SELECT public.injection_points_set_local();", pg_conn)
    pg_conn.commit()
    run_command(
        f"SELECT public.injection_points_attach('{DIFF_INJECTION_POINT}', 'error');",
        pg_conn,
    )


def test_append_only_commit_skips_the_diff(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_injection_extension,
):
    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table
    qualified_name = f"{TEST_TABLE_NAMESPACE}.{table_name}"

    run_command(f"INSERT INTO {qualified_name} VALUES (1)", pg_conn)
    pg_conn.commit()

    error_on_data_file_diff(pg_conn)

    run_command(f"INSERT INTO {qualified_name} VALUES (2)", pg_conn)
    run_command(
        f"INSERT INTO {qualified_name} SELECT i FROM generate_series(3,10)i", pg_conn
    )

    assert run_command("COMMIT;", pg_conn, raise_error=False) is None

    assert run_query(f"SELECT count(*) FROM {qualified_name}", pg_conn)[0][0] == 10
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


def test_commit_with_a_delete_runs_the_diff(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_injection_extension,
):
    """Control for the test above: a commit that removed a file still diffs."""

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table
    qualified_name = f"{TEST_TABLE_NAMESPACE}.{table_name}"

    run_command(
        f"INSERT INTO {qualified_name} SELECT i FROM generate_series(1,10)i", pg_conn
    )
    pg_conn.commit()

    error_on_data_file_diff(pg_conn)

    # deletes every row, so the data file is removed rather than kept with a
    # delete file next to it, whichever way the planner would go on a subset
    run_command(f"DELETE FROM {qualified_name}", pg_conn)

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert error is not None
    assert DIFF_INJECTION_POINT in error

    run_command(
        f"SELECT public.injection_points_detach('{DIFF_INJECTION_POINT}');",
        pg_conn,
    )
    pg_conn.commit()

    # the failed commit left the table as it was, and the delete works now
    assert run_query(f"SELECT count(*) FROM {qualified_name}", pg_conn)[0][0] == 10

    run_command(f"DELETE FROM {qualified_name}", pg_conn)
    pg_conn.commit()

    assert run_query(f"SELECT count(*) FROM {qualified_name}", pg_conn)[0][0] == 0
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


def test_every_write_shape_lands_in_metadata(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
):
    """The metadata has to match the data files whichever path the commit took."""

    table_name = create_iceberg_table
    qualified_name = f"{TEST_TABLE_NAMESPACE}.{table_name}"

    # add only, one file
    run_command(f"INSERT INTO {qualified_name} VALUES (1)", pg_conn)
    pg_conn.commit()
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)

    # add only, several files in one transaction
    run_command(
        f"INSERT INTO {qualified_name} SELECT i FROM generate_series(2,100)i", pg_conn
    )
    run_command(f"INSERT INTO {qualified_name} VALUES (101)", pg_conn)
    pg_conn.commit()
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)

    # add and remove in the same transaction
    run_command(f"INSERT INTO {qualified_name} VALUES (102)", pg_conn)
    run_command(f"DELETE FROM {qualified_name} WHERE id = 1", pg_conn)
    pg_conn.commit()
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)

    # a file added in a subtransaction that rolled back must not be added
    run_command(f"INSERT INTO {qualified_name} VALUES (103)", pg_conn)
    run_command("SAVEPOINT s1", pg_conn)
    run_command(f"INSERT INTO {qualified_name} VALUES (999)", pg_conn)
    run_command("ROLLBACK TO SAVEPOINT s1", pg_conn)
    run_command(f"INSERT INTO {qualified_name} VALUES (104)", pg_conn)
    pg_conn.commit()
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)

    # update, which removes and adds
    run_command(f"UPDATE {qualified_name} SET id = id + 1000 WHERE id > 100", pg_conn)
    pg_conn.commit()
    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)

    assert run_query(f"SELECT count(*) FROM {qualified_name}", pg_conn)[0][0] == 103
    assert (
        run_query(f"SELECT count(*) FROM {qualified_name} WHERE id = 999", pg_conn)[0][
            0
        ]
        == 0
    )
