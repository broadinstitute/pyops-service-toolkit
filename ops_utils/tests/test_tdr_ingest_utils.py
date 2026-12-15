import json
import pytest
import responses
from unittest.mock import MagicMock, patch

from ops_utils.request_util import RunRequest
from ops_utils.tdr_utils.tdr_api_utils import TDR
from ops_utils.terra_util import TerraWorkspace
from ops_utils.tdr_utils.tdr_ingest_utils import (
    ConvertTerraTableInfoForIngest,
    GetPermissionsForWorkspaceIngest,
    FilterAndBatchIngest,
    BatchIngest
)

mock_token = MagicMock()
request_util = RunRequest(token=mock_token)

TEST_DATASET_ID = "882da372-ab26-4598-b9d2-bca61806e6f7"
TEST_BILLING_PROJECT = "ops-integration-billing"
TEST_WORKSPACE_NAME = "sn_testing_Staging"


class TestTDRIngestUtils:
    tdr = TDR(request_util=request_util)
    workspace = TerraWorkspace(
        billing_project=TEST_BILLING_PROJECT,
        workspace_name=TEST_WORKSPACE_NAME,
        request_util=request_util
    )

    def test_convert_terra_table_info_for_ingest(self):
        terra_metrics = [
            {'attributes': {'column_a': 'aksfj', 'column_c': 'bbb', 'column_b': 'eugneu'}, 'entityType': 'sample', 'name': 'sample_a'}, {'attributes': {'column_a': '390f', 'column_c': 'fnnnf', 'column_b': 'jfa9f'}, 'entityType': 'sample', 'name': 'sample_b'}, {'attributes': {'column_a': '3jj39fj', 'column_c': '000sf9', 'column_b': 'jffnai'}, 'entityType': 'sample', 'name': 'sample_c'}
        ]
        converted_metrics = ConvertTerraTableInfoForIngest(
            table_metadata=terra_metrics,
            columns_to_ignore=['column_a'],
            tdr_row_id="sample_id"
        ).run()
        expected_converted_metrics = [{'sample_id': 'sample_a', 'column_c': 'bbb', 'column_b': 'eugneu'}, {'sample_id': 'sample_b', 'column_c': 'fnnnf', 'column_b': 'jfa9f'}, {'sample_id': 'sample_c', 'column_c': '000sf9', 'column_b': 'jffnai'}]
        assert converted_metrics == expected_converted_metrics

    @responses.activate
    def test_get_permissions_for_workspace_ingest(self):
        responses._add_from_file(file_path="ops_utils/tests/data/tdr_ingest_util/get_permissions_for_workspace_ingest.yaml")
        dataset_info = self.tdr.get_dataset_info(dataset_id=TEST_DATASET_ID).json()
        GetPermissionsForWorkspaceIngest(
            terra_workspace=self.workspace,
            dataset_info=dataset_info,
            added_to_auth_domain=True,
        ).run()
        assert True

    @responses.activate
    def test_filter_and_batch_ingest(self):
        responses._add_from_file(file_path="ops_utils/tests/data/tdr_ingest_util/filter_and_batch_ingest.yaml")
        FilterAndBatchIngest(
            tdr=self.tdr,
            filter_existing_ids=True,
            unique_id_field="sample_id",
            table_name="sample",
            ingest_metadata=[
                {'sample_id': 'sample_a', 'column_c': 'bbb', 'column_b': 'eugneu',
                 'test_file': 'gs://fc-secure-e3595d39-4029-45ff-81cf-28be21a98c53/test.1.txt'},
                {'sample_id': 'sample_b', 'column_c': 'fnnnf', 'column_b': 'jfa9f',
                 'test_file': 'gs://fc-secure-e3595d39-4029-45ff-81cf-28be21a98c53/test.2.txt'},
                {'sample_id': 'sample_c', 'column_c': '000sf9', 'column_b': 'jffnai',
                 'test_file': 'gs://fc-secure-e3595d39-4029-45ff-81cf-28be21a98c53/test.3.txt'}
            ],
            dataset_id=TEST_DATASET_ID,
            ingest_waiting_time_poll=5,
            ingest_batch_size=2,
            bulk_mode=False,
            update_strategy="replace",
            load_tag="test_load_tag",
            test_ingest=False,
            file_to_uuid_dict={'/fake/file': 'fake_uuid'},
            schema_info={
                "name": "sample",
                "columns": [
                    {
                        "name": "sample_id",
                        "datatype": "string",
                        "array_of": False,
                        "required": True
                    },
                    {
                        "name": "column_a",
                        "datatype": "string",
                        "array_of": False,
                        "required": False
                    },
                    {
                        "name": "column_b",
                        "datatype": "string",
                        "array_of": False,
                        "required": False
                    },
                    {
                        "name": "column_c",
                        "datatype": "string",
                        "array_of": False,
                        "required": False
                    },
                    {
                        "name": "test_file",
                        "datatype": "fileref",
                        "array_of": False,
                        "required": False
                    }
                ],
                "primaryKey": [
                    "sample_id"
                ]
            }
        ).run()
        assert True


class TestBatchIngest:
    """Tests for ingesting from a list versus lazily from an iterator"""

    @staticmethod
    def _batch_ingest(ingest_metadata, batch_size=2, **kwargs):
        return BatchIngest(
            ingest_metadata=ingest_metadata,
            tdr=MagicMock(),
            target_table_name="tbl",
            dataset_id=TEST_DATASET_ID,
            batch_size=batch_size,
            bulk_mode=False,
            **kwargs
        )

    @staticmethod
    def _run_and_capture_batches(batch_ingest):
        """Run the ingest while recording the records sent to TDR for each batch."""
        sent = []
        with patch("ops_utils.tdr_utils.tdr_ingest_utils.StartAndMonitorIngest") as start_and_monitor:
            start_and_monitor.side_effect = lambda **kw: MagicMock(run=lambda: sent.append(kw["ingest_records"]))
            batch_ingest.run()
        return sent

    @staticmethod
    def _ids(batches):
        return [[record["id"] for record in batch] for batch in batches]

    def test_list_is_ingested_in_batches(self):
        rows = [{"id": str(i)} for i in range(5)]
        sent = self._run_and_capture_batches(self._batch_ingest(rows))
        assert self._ids(sent) == [["0", "1"], ["2", "3"], ["4"]]

    def test_iterator_is_ingested_in_the_same_batches(self):
        rows = [{"id": str(i), "n": i} for i in range(5)]
        from_list = self._run_and_capture_batches(self._batch_ingest(list(rows)))
        from_iterator = self._run_and_capture_batches(self._batch_ingest(iter(rows)))
        # every record gets a timestamp when reformatted so compare everything but that
        for batches in (from_list, from_iterator):
            for batch in batches:
                for record in batch:
                    record.pop("last_modified_date")
        assert from_iterator == from_list

    def test_iterator_is_only_read_one_batch_at_a_time(self):
        pulled = []
        sent = []

        def rows():
            for i in range(7):
                pulled.append(i)
                yield {"id": str(i)}

        batch_ingest = self._batch_ingest(rows(), batch_size=3)
        with patch("ops_utils.tdr_utils.tdr_ingest_utils.StartAndMonitorIngest") as start_and_monitor:
            # record how much of the iterator had been consumed when each batch was sent to TDR
            start_and_monitor.side_effect = lambda **kw: MagicMock(run=lambda: sent.append(len(pulled)))
            batch_ingest.run()
        assert sent == [3, 6, 7]

    def test_iterator_of_nothing_ingests_nothing(self):
        assert self._run_and_capture_batches(self._batch_ingest(iter([]))) == []

    def test_rows_dropped_when_reformatting_do_not_stop_iterator_ingest(self):
        # a row that does not match the provided schema is dropped, leaving the first batch empty
        schema_info = {"n": {"datatype": "int64"}}
        rows = iter([{"id": "bad", "n": "x"}, {"id": "bad2", "n": "y"}, {"id": "good", "n": 3}])
        sent = self._run_and_capture_batches(self._batch_ingest(rows, schema_info=schema_info))
        assert self._ids(sent) == [["good"]]

    def test_mixed_lists_and_non_lists_are_only_made_consistent_for_a_list(self):
        rows = [{"id": "a", "tags": ["x"]}, {"id": "b", "tags": "y"}]
        from_list = self._run_and_capture_batches(self._batch_ingest(list(rows), batch_size=10))
        assert [r["tags"] for r in from_list[0]] == [["x"], ["y"]]
        from_iterator = self._run_and_capture_batches(self._batch_ingest(iter(rows), batch_size=10))
        assert [r["tags"] for r in from_iterator[0]] == [["x"], "y"]

    def test_test_ingest_exits_after_first_batch_of_iterator(self):
        pulled = []

        def rows():
            for i in range(10):
                pulled.append(i)
                yield {"id": str(i)}

        with pytest.raises(SystemExit):
            self._run_and_capture_batches(self._batch_ingest(rows(), batch_size=2, test_ingest=True))
        assert pulled == [0, 1]


class TestReformatWithSchemaInfo:
    """Values are cast to the schema's types without changing them, and files are only ingested for file columns"""

    @staticmethod
    def _reformat(rows, schema_info):
        from ops_utils.tdr_utils.tdr_ingest_utils import ReformatMetricsForIngest
        reformatted = ReformatMetricsForIngest(ingest_metadata=rows, schema_info=schema_info).run()
        for row in reformatted:
            row.pop("last_modified_date")
        return reformatted

    def test_values_are_cast_to_their_column_types(self):
        schema_info = {
            "n": {"datatype": "int64", "array_of": False},
            "flag": {"datatype": "boolean", "array_of": False},
            "tags": {"datatype": "string", "array_of": True},
            "day": {"datatype": "date", "array_of": False},
        }
        rows = [{"id": "a", "n": "3", "flag": "false", "tags": ["x", "y"], "day": "2024-01-31T00:00:00"}]
        assert self._reformat(rows, schema_info) == [
            {"id": "a", "n": 3, "flag": False, "tags": ["x", "y"], "day": "2024-01-31"}
        ]

    def test_gs_paths_are_only_ingested_as_files_in_file_columns(self):
        schema_info = {
            "cram": {"datatype": "fileref", "array_of": False},
            "path_as_text": {"datatype": "string", "array_of": False},
        }
        rows = [{"cram": "gs://bucket/a.cram", "path_as_text": "gs://bucket/b.txt", "other": "gs://bucket/c.txt"}]
        reformatted = self._reformat(rows, schema_info)[0]
        assert reformatted["cram"] == {"sourcePath": "gs://bucket/a.cram", "targetPath": "/a.cram"}
        assert reformatted["path_as_text"] == "gs://bucket/b.txt"
        # a column not in the schema keeps the old behaviour
        assert reformatted["other"] == {"sourcePath": "gs://bucket/c.txt", "targetPath": "/c.txt"}

    def test_row_with_value_that_cannot_be_cast_is_left_out(self):
        schema_info = {"n": {"datatype": "int64", "array_of": False}}
        assert self._reformat([{"id": "a", "n": "3.5"}, {"id": "b", "n": "4"}], schema_info) == [{"id": "b", "n": 4}]


class TestLastModifiedDate:
    @staticmethod
    def _reformat(rows, schema_info=None):
        from ops_utils.tdr_utils.tdr_ingest_utils import ReformatMetricsForIngest
        return ReformatMetricsForIngest(ingest_metadata=rows, schema_info=schema_info).run()

    def test_always_set_when_schema_does_not_have_it(self):
        row = self._reformat([{"id": "a", "last_modified_date": "2020-01-01"}])[0]
        assert row["last_modified_date"] != "2020-01-01"
        assert "T" in row["last_modified_date"]

    def test_value_in_row_is_kept_when_schema_has_the_column(self):
        schema_info = {"last_modified_date": {"datatype": "date", "array_of": False}}
        row = self._reformat([{"id": "a", "last_modified_date": "2020-01-01"}], schema_info)[0]
        assert row["last_modified_date"] == "2020-01-01"

    def test_set_to_fit_a_date_column(self):
        schema_info = {"last_modified_date": {"datatype": "date", "array_of": False}}
        row = self._reformat([{"id": "a"}], schema_info)[0]
        assert len(row["last_modified_date"]) == len("2024-01-31")


class TestUpdateStrategy:
    """TDR only recognises lowercase append/replace/merge, and treats anything else as append without an error"""

    @pytest.mark.parametrize("given,sent", [
        ("REPLACE", "replace"), ("replace", "replace"), (" Append ", "append"), ("MERGE", "merge"),
        ("UPDATE", "merge"), ("update", "merge"),
    ])
    def test_strategy_is_sent_as_tdr_expects(self, given, sent):
        from ops_utils.tdr_utils.tdr_ingest_utils import StartAndMonitorIngest
        ingest = StartAndMonitorIngest(
            tdr=MagicMock(), ingest_records=[{"id": "a"}], target_table_name="tbl", dataset_id=TEST_DATASET_ID,
            load_tag="tag", bulk_mode=False, update_strategy=given, waiting_time_to_poll=1
        )
        assert json.loads(ingest._create_ingest_dataset_request())["updateStrategy"] == sent

    def test_batch_ingest_sends_normalized_strategy(self):
        sent = []
        with patch("ops_utils.tdr_utils.tdr_ingest_utils.StartAndMonitorIngest") as start_and_monitor:
            start_and_monitor.side_effect = lambda **kw: MagicMock(run=lambda: sent.append(kw["update_strategy"]))
            TestBatchIngest._batch_ingest([{"id": "a"}], update_strategy="REPLACE").run()
        assert sent == ["replace"]

    def test_unsupported_strategy_fails_before_anything_is_ingested(self):
        with patch("ops_utils.tdr_utils.tdr_ingest_utils.StartAndMonitorIngest") as start_and_monitor:
            with pytest.raises(ValueError, match="'upsert' is not supported by TDR"):
                TestBatchIngest._batch_ingest([{"id": "a"}], update_strategy="upsert").run()
        start_and_monitor.assert_not_called()
